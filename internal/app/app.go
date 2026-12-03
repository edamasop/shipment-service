package app

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"shipment-service/internal/config"
	delivery "shipment-service/internal/delivery/http"
	"shipment-service/internal/repository"
	"shipment-service/internal/server"
	"shipment-service/internal/service"
	"strings"
	"syscall"
	"time"

	"github.com/edamasop/auth/auth"
	"github.com/edamasop/events"
	"github.com/edamasop/messaging"
	lokilog "github.com/edamasop/observability/logging"
	"github.com/edamasop/observability/tracing"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

func Run() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg := config.Load()
	log := logrus.New()
	log.SetOutput(os.Stdout)
	level, err := logrus.ParseLevel(cfg.Loglevel)
	if err != nil {
		log.WithError(err).Warn("invalid LOGLEVEL; using info")
		level = logrus.InfoLevel
	}
	log.SetLevel(level)

	if err := cfg.Validate(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	entry := logrus.NewEntry(log)
	startedAt := time.Now()

	// Logs go to stdout as before; the hook adds a best-effort copy to Loki so
	// one request can be followed across services and linked from Tempo.
	if cfg.LokiURL != "" {
		lokiHook := lokilog.NewLokiHook(cfg.LokiURL, "shipment-service")
		log.AddHook(lokiHook)
		defer lokiHook.Close()
		log.WithField("url", cfg.LokiURL).Info("loki log shipping enabled")
	}

	// Tracing is best-effort: an unreachable Tempo must not keep the service
	// from starting, so initialization errors are logged and ignored.
	shutdownTracing, traceErr := tracing.Init(ctx, tracing.Config{
		ServiceName: "shipment-service",
		Endpoint:    cfg.TracingEndpoint,
		Environment: cfg.Environment,
	})
	if traceErr != nil {
		log.WithError(traceErr).Warn("tracing initialization failed; continuing without traces")
	} else {
		defer func() {
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutdownCancel()
			if err := shutdownTracing(shutdownCtx); err != nil {
				log.WithError(err).Warn("tracer shutdown failed")
			}
		}()
		if cfg.TracingEndpoint != "" {
			log.WithField("endpoint", cfg.TracingEndpoint).Info("tracing enabled")
		}
	}

	poolConfig, err := pgxpool.ParseConfig(cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("Invalid PostgreSQL DSN: %v", err)
	}
	poolConfig.ConnConfig.Tracer = tracing.NewPGXTracer()

	dbPool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		log.Fatalf("Unable to connect to PostgreSQL: %v", err)
	}
	defer dbPool.Close()

	if err := dbPool.Ping(ctx); err != nil {
		log.Fatalf("PostgreSQL ping failed: %v", err)
	}
	log.Info("connected to PostgreSQL")

	producerCfg := messaging.ProducerConfig{
		BootstrapServers:       strings.Join(cfg.KafkaBrokers, ","),
		Topic:                  cfg.KafkaProducerTopic,
		EnableLogging:          true,
		LogOutput:              os.Stdout,
		ErrOutput:              os.Stderr,
		MaxAttempts:            3,
		AllowAutoTopicCreation: true,
	}

	producer, err := messaging.NewKafkaProducer(producerCfg)
	if err != nil {
		log.Fatalf("Failed to initialize Kafka producer: %v", err)
	}
	log.Info("connected to Kafka producer")

	repos := repository.NewRepository(dbPool)
	services := service.NewServices(repos, entry)
	paymentConsumer := service.NewPaymentConsumer(services.Shipment, entry)
	consumer, err := messaging.NewKafkaConsumer(messaging.ConsumerConfig{
		BootstrapServers: strings.Join(cfg.KafkaBrokers, ","),
		GroupID:          cfg.KafkaGroupID,
		Topics:           cfg.KafkaConsumerTopics,
		EnableLogging:    true,
		LogOutput:        os.Stdout,
		ErrOutput:        os.Stderr,
		ManualCommit:     true,
		MaxRetries:       3,
		ErrorBackoff:     2 * time.Second,
		ReadTimeout:      5 * time.Second,
		EnableDLQ:        true,
		DLQTopic:         cfg.KafkaProducerTopic + ".dlq",
	})

	if err != nil {
		log.Fatalf("create Kafka consumer: %v", err)
	}

	consumer.RegisterHandler(
		string(events.PaymentStatusSuccessful),
		messaging.WithEventAttributes(
			service.PaymentSuccessfulEventAttributes,
			paymentConsumer.HandlePaymentSuccessful,
		),
	)
	consumer.RegisterHandler(
		string(events.PaymentStatusRefunded),
		messaging.WithEventAttributes(
			service.PaymentRefundedEventAttributes,
			paymentConsumer.HandlePaymentRefunded,
		),
	)
	go consumer.Start(ctx)
	log.WithField("topics", cfg.KafkaConsumerTopics).Info("Kafka payment consumer started")

	poller := service.NewOutboxPoller(repos.Outbox, producer, entry)
	poller.Start(ctx)

	authManager := auth.NewManager(cfg.AuthJWTSecret, 24*time.Hour)

	handlerChain := delivery.NewRouter(delivery.NewHandlers(services, entry), delivery.Options{
		AllowedOrigins: cfg.AllowedOrigins,
		Auth:           authManager,
		Monitoring: delivery.MonitoringDeps{
			Service:  "shipment-service",
			DB:       dbPool,
			DBStats:  dbPool,
			Consumer: consumer,
			Producer: producer,
			Outbox:   poller,
			Log:      entry,
			Started:  startedAt,
		},
	})

	svr, err := server.NewServer(cfg, handlerChain)
	if err != nil {
		log.Fatalf("create HTTP server: %v", err)
	}

	serverErr := make(chan error, 1)
	go func() {
		log.WithField("port", cfg.Port).Info("HTTP server started")
		serverErr <- svr.Run()
	}()

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.WithError(err).Error("HTTP server stopped unexpectedly")
		}
	}

	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	if err := svr.Shutdown(shutdownCtx); err != nil {
		log.WithError(err).Error("graceful HTTP shutdown failed")
	}
	poller.Wait()
	if err := consumer.Close(); err != nil {
		log.WithError(err).Error("close Kafka consumer")
	}
	if err := producer.Close(); err != nil {
		log.WithError(err).Error("close Kafka producer")
	}
}
