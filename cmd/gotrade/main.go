package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"

	"gotrade/internal/auth"
	"gotrade/internal/cache"
	"gotrade/internal/config"
	"gotrade/internal/jobs"
	"gotrade/internal/merchant"
	"gotrade/internal/mq"
	"gotrade/internal/order"
	"gotrade/internal/outbox"
	"gotrade/internal/payment"
	"gotrade/internal/product"
	"gotrade/internal/ratelimit"
	"gotrade/internal/store"
)

const (
	kafkaTopicPartitions  = 3
	kafkaStartupTimeout   = 5 * time.Second
	httpShutdownTimeout   = 10 * time.Second
	workerShutdownTimeout = 10 * time.Second
	workerRestartDelay    = time.Second
	httpReadHeaderTimeout = 5 * time.Second
	httpReadTimeout       = 15 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 60 * time.Second
)

func main() {
	cfg := config.Load()
	configureGinMode(cfg.AppEnv)

	// 1. Connect MySQL (authoritative system of record; required at startup).
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		log.Fatalf("FATAL: connect mysql: %v", err)
	}

	// 2. Connect Redis best-effort so the API still boots in degraded mode if Redis is down.
	rdb, err := store.NewRedisBestEffort(cfg.RedisAddr, cfg.RedisPassword)
	if err != nil {
		log.Printf("WARN: redis unavailable at startup (%s), running in degraded mode: %v", cfg.RedisAddr, err)
	}

	// 3. Ensure Kafka topic and create Kafka producer best-effort.
	topicCtx, topicCancel := context.WithTimeout(context.Background(), kafkaStartupTimeout)
	if err := store.EnsureKafkaTopic(topicCtx, cfg.KafkaBrokers, cfg.KafkaPaymentTopic, kafkaTopicPartitions); err != nil {
		log.Printf("WARN: ensure kafka topic %q failed (continuing best-effort): %v", cfg.KafkaPaymentTopic, err)
	}
	topicCancel()

	kafkaClient, err := store.NewKafkaProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Printf("WARN: create kafka producer failed (continuing in degraded mode): %v", err)
	}

	// 4. Instantiate domain services and HTTP handlers.
	authSvc := auth.NewService(db, cfg)
	authHandler := auth.NewHandler(authSvc)

	merchantSvc := merchant.NewService(db, authSvc, cfg.DefaultMockWebhookURL)
	merchantHandler := merchant.NewHandler(merchantSvc)

	skuCache := cache.NewSKUCache(db, rdb, cfg.CacheEnabled)
	productSvc := product.NewService(db, merchantSvc, skuCache, skuCache)
	productHandler := product.NewHandler(productSvc)

	limiter := ratelimit.NewLimiter(rdb, cfg)

	orderSvc := order.NewService(db, cfg)
	orderHandler := order.NewHandler(orderSvc, auth.GetUserID)

	paymentSvc := payment.NewService(db, cfg)
	paymentHandler := payment.NewHandler(paymentSvc, cfg, auth.GetUserID)

	// 5. Wire Gin router.
	router := buildRouter(
		cfg,
		db,
		rdb,
		authSvc,
		authHandler,
		merchantHandler,
		productHandler,
		limiter,
		orderHandler,
		paymentHandler,
	)

	// 6. Logical worker isolation: start supervised background workers only when enabled.
	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	var workerWG sync.WaitGroup
	var webhookConsumer *mq.WebhookConsumer

	if cfg.WorkerEnabled {
		if kafkaClient != nil {
			relay := outbox.NewRelay(db, mq.NewKafkaPublisher(kafkaClient), cfg)
			startSupervisedWorker(workerCtx, &workerWG, "outbox-relay", relay.Run)
		} else {
			log.Printf("WARN: kafka producer unavailable; outbox-relay worker not started")
		}

		consumer, consumerErr := mq.NewWebhookConsumer(db, cfg)
		if consumerErr != nil {
			log.Printf("WARN: create kafka webhook consumer failed (continuing without webhook consumer): %v", consumerErr)
		} else {
			webhookConsumer = consumer
			startSupervisedWorker(workerCtx, &workerWG, "kafka-webhook-consumer", webhookConsumer.Run)
		}

		timeoutScanner := jobs.NewTimeoutScanner(db, orderSvc, cfg)
		startSupervisedWorker(workerCtx, &workerWG, "timeout-order-scanner", timeoutScanner.Run)
		log.Printf("INFO: background workers enabled (outbox-relay, kafka-webhook-consumer, timeout-order-scanner)")
	} else {
		log.Printf("INFO: background workers disabled (WORKER_ENABLED=false)")
	}

	// 7. Start HTTP server and handle graceful shutdown on SIGINT / SIGTERM.
	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	srvErrCh := make(chan error, 1)
	go func() {
		log.Printf("INFO: gotrade listening on %s (env=%s worker_enabled=%t)", cfg.HTTPAddr, cfg.AppEnv, cfg.WorkerEnabled)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			srvErrCh <- err
		}
		close(srvErrCh)
	}()

	exitCode := 0
	select {
	case srvErr := <-srvErrCh:
		if srvErr != nil {
			log.Printf("ERROR: http server failed: %v", srvErr)
			exitCode = 1
		}
	case <-sigCtx.Done():
		log.Printf("INFO: shutdown signal received, stopping gotrade...")
	}

	// Cancel background workers first so loops stop accepting new batches immediately.
	cancelWorkers()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
	defer shutdownCancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("WARN: http server graceful shutdown error: %v", err)
	}

	waitForWorkers(&workerWG, workerShutdownTimeout)

	// Close infrastructure clients cleanly after HTTP handlers and workers have drained.
	if webhookConsumer != nil {
		webhookConsumer.Close()
	}
	if kafkaClient != nil {
		kafkaClient.Close()
	}
	if rdb != nil {
		if err := rdb.Close(); err != nil {
			log.Printf("WARN: close redis: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		log.Printf("WARN: close mysql: %v", err)
	}

	log.Printf("INFO: gotrade stopped cleanly")
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func buildRouter(
	cfg config.Config,
	db *sqlx.DB,
	rdb *redis.Client,
	authSvc *auth.Service,
	authHandler *auth.Handler,
	merchantHandler *merchant.Handler,
	productHandler *product.Handler,
	limiter *ratelimit.Limiter,
	orderHandler *order.Handler,
	paymentHandler *payment.Handler,
) *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery(), requestLogger())

	r.GET("/healthz", func(c *gin.Context) {
		components := store.CheckHealth(c.Request.Context(), db, rdb, cfg.KafkaBrokers)
		if components["mysql"] == "ok" {
			overall := "ok"
			if components["redis"] != "ok" || components["kafka"] != "ok" {
				overall = "degraded"
			}
			c.JSON(http.StatusOK, gin.H{
				"status":     overall,
				"components": components,
			})
			return
		}
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"status":     "unhealthy",
			"components": components,
		})
	})

	v1 := r.Group("/api/v1")

	// Public routes.
	authHandler.RegisterRoutes(v1)
	productHandler.RegisterPublicRoutes(v1)
	paymentHandler.RegisterInternalRoutes(v1)

	// Authenticated routes.
	authed := v1.Group("", authSvc.AuthMiddleware())
	merchantHandler.RegisterAuthenticatedRoutes(authed)
	orderHandler.RegisterRoutes(authed, limiter.OrderRateLimitMiddleware(auth.GetUserID))
	paymentHandler.RegisterAuthenticatedRoutes(authed)
	paymentHandler.RegisterDemoRoutes(authed)

	// Merchant-only routes.
	merchantGrp := authed.Group("", authSvc.RequireMerchant())
	merchantHandler.RegisterMerchantRoutes(merchantGrp)
	productHandler.RegisterMerchantRoutes(merchantGrp)

	// Static frontend assets (served from project root's web/ directory).
	r.Static("/static", "web")
	r.GET("/", func(c *gin.Context) {
		c.File("web/index.html")
	})

	return r
}

func startSupervisedWorker(ctx context.Context, wg *sync.WaitGroup, name string, run func(context.Context)) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if ctx.Err() != nil {
				return
			}

			panicked := false
			func() {
				defer func() {
					if r := recover(); r != nil {
						panicked = true
						log.Printf("ERROR: worker %s panicked: %v\n%s", name, r, debug.Stack())
					}
				}()
				run(ctx)
			}()

			if ctx.Err() != nil {
				return
			}
			if !panicked {
				log.Printf("WARN: worker %s exited unexpectedly, restarting in %s", name, workerRestartDelay)
			}

			timer := time.NewTimer(workerRestartDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
}

func waitForWorkers(wg *sync.WaitGroup, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		log.Printf("WARN: timed out waiting %s for background workers to exit", timeout)
	}
}

func configureGinMode(appEnv string) {
	switch strings.ToLower(strings.TrimSpace(appEnv)) {
	case "prod", "production", "release", "bench":
		gin.SetMode(gin.ReleaseMode)
	case "test":
		gin.SetMode(gin.TestMode)
	default:
		gin.SetMode(gin.ReleaseMode)
	}
}

func requestLogger() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		path := c.Request.URL.Path
		if raw := c.Request.URL.RawQuery; raw != "" {
			path += "?" + raw
		}

		c.Next()

		log.Printf("%s %s %d %s", c.Request.Method, path, c.Writer.Status(), time.Since(start).Round(time.Microsecond))
	}
}
