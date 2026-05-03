package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/PlatformCore/middleware/adminshield"
	"github.com/gin-gonic/gin"

	"dift_userinfo_go/user-incentive-history-service/config"
	db "dift_userinfo_go/user-incentive-history-service/db/postgres"
	"dift_userinfo_go/user-incentive-history-service/handler"
	httpadapter "dift_userinfo_go/user-incentive-history-service/internal/adapter/http"
	kafkaAdapter "dift_userinfo_go/user-incentive-history-service/internal/adapter/kafka"
	natsadmin "dift_userinfo_go/user-incentive-history-service/internal/adapter/nats_admin"
	repository "dift_userinfo_go/user-incentive-history-service/internal/adapter/repository"
	kafkaInfra "dift_userinfo_go/user-incentive-history-service/internal/integration/kafka"
	"dift_userinfo_go/user-incentive-history-service/internal/service"
	"dift_userinfo_go/user-incentive-history-service/internal/servicecore"
	eventing "dift_userinfo_go/user-incentive-history-service/internal/servicecore/eventing"
	"github.com/nats-io/nats.go"
)

func main() {
	_ = servicecore.NewEngineUnifiedBundle(servicecore.LoadEngineUnifiedConfigFromEnv("user-insentive-history"))
	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "config/config.yaml"
	}

	httpPort := os.Getenv("HTTP_PORT")
	if httpPort == "" {
		httpPort = "8080"
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		log.Fatal(err)
	}

	dbConn, err := db.NewPostgres(db.Config{DSN: cfg.Database.DSN})
	if err != nil {
		log.Fatal(err)
	}
	defer dbConn.Close()

	repo := repository.NewPostgresRepository(dbConn)
	svc := service.NewIncentiveService(repo)

	consumerAdapter := kafkaAdapter.NewIncentiveConsumer(svc)
	consumer := kafkaInfra.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.GroupID, cfg.Kafka.IncentiveTopic)
	reliableConsumer, err := eventing.NewReliableConsumer()
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()
	go consumer.Consume(reliableConsumer.Wrap(context.Background(), cfg.Kafka.IncentiveTopic, consumerAdapter.Handle))

	if natsURL := strings.TrimSpace(os.Getenv("NATS_URL")); natsURL != "" {
		nc, err := nats.Connect(natsURL)
		if err != nil {
			log.Printf("nats_connect_failed: %v", err)
		} else {
			subject := strings.TrimSpace(os.Getenv("ADMIN_CONTROL_SUBJECT"))
			if subject == "" {
				subject = "admin.control.user-insentive-history.command"
			}
			err = natsadmin.Subscribe(context.Background(), nc, subject, func(ctx context.Context, cmd natsadmin.Command) error {
				log.Printf("admin_nats_command action=%s idempotency=%s", cmd.Action, cmd.IdempotencyKey)
				return nil
			})
			if err != nil {
				log.Printf("nats_admin_subscribe_failed subject=%s err=%v", subject, err)
			}
			defer nc.Close()
		}
	}

	mw := httpadapter.NewMiddlewareSet("user-insentive-history")
	r := gin.Default()
	r.Use(
		httpadapter.Recover(mw),
		httpadapter.AccessLog(mw),
		httpadapter.RateLimit(mw),
	)
	incentiveHandler := handler.NewIncentiveHandler(svc)
	r.GET("/users/:user_id/incentives", incentiveHandler.GetUserIncentives)
	admin := r.Group("/api/v1/admin", adminshield.GinRequireRoles("SUPER_ADMIN", "ADMIN", "EDITOR", "VIEWER"))
	admin.GET("/user-incentives/:user_id", incentiveHandler.GetUserIncentives)
	admin.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok", "service": "user-insentive-history", "admin": true})
	})
	r.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})
	r.POST("/internal/admin/control", func(c *gin.Context) {
		secret := strings.TrimSpace(os.Getenv("ADMIN_CONTROL_SHARED_SECRET"))
		if secret != "" && c.GetHeader("X-Admin-Secret") != secret {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		var req map[string]any
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid_json"})
			return
		}
		action, _ := req["action"].(string)
		if strings.TrimSpace(action) == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "action_required"})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{"accepted": true, "service": "user-insentive-history", "action": action})
	})
	go func() {
		if err := r.Run(":" + httpPort); err != nil {
			log.Fatal(err)
		}
	}()

	log.Println("user-incentive-history-service started")
	waitForShutdown()
}

func waitForShutdown() {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
}
