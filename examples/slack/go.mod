module example.org/batuta-slack

go 1.26.11

require (
	golang.org/x/net v0.64.0
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
	trustcode.me/batuta/engine v0.0.0
)

require (
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
)

replace trustcode.me/batuta/engine => ../../engine
