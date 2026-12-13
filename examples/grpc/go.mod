// The gRPC streaming transport for coherent lives in its own module so the core
// library stays dependency-free. Import it only if you use the gRPC source.
module github.com/sagarsinghdev/coherent/examples/grpc

go 1.26.0

require (
	github.com/sagarsinghdev/coherent v0.2.0
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb // indirect
)
