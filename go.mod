module github.com/tycheg/reasonr-kafka

go 1.27.4

require (
	// franz-go v1.22.2 and later require lz4 v4.1.33, and lz4 v4.1.32 and
	// later do not assemble on amd64 in a binary plugin: a plugin built for
	// reasonrd compiles the lz4 reasonrd links.
	github.com/twmb/franz-go v1.22.1
	github.com/twmb/franz-go/pkg/kmsg v1.15.2
	github.com/tycheg/reasonr-engine/port v0.3.0
)

require (
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/pierrec/lz4/v4 v4.1.31 // indirect; see franz-go
)
