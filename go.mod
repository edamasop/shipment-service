module shipment-service

go 1.26

require (
	github.com/edamasop/auth v0.0.0
	github.com/edamasop/events v0.0.0-20260808155640-5daae380ac89
	github.com/edamasop/messaging v0.0.0-20260725181826-8ff0ed2e25db
	github.com/edamasop/observability v0.0.0-20261203033606-64f5427ae633
	github.com/jackc/pgx/v5 v5.10.0
	github.com/joho/godotenv v1.5.1
	github.com/sirupsen/logrus v1.9.4
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	github.com/segmentio/kafka-go v0.4.51 // indirect
	github.com/shopspring/decimal v1.4.0 // indirect
	golang.org/x/sync v0.17.0 // indirect
	golang.org/x/sys v0.13.0 // indirect
	golang.org/x/text v0.29.0 // indirect
)

replace github.com/edamasop/auth => ../auth-service

replace github.com/edamasop/observability => ../observability
