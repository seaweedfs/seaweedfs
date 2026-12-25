# A custom gRPC port has to be part of the addresses the other roles dial.
#   cd terraform/modules/core && tofu test

variables {
  weed_binary = "/usr/bin/weed"
}

run "custom_grpc_ports_reach_the_peer_addresses" {
  command = plan
  variables {
    master = {
      grpc_port = 29333
      nodes = {
        m0 = { address = "10.0.0.10" }
        m1 = { address = "10.0.0.11", grpc_port = 29334 }
      }
    }
    volume = { nodes = { v0 = { address = "10.0.0.20" } } }
    filer  = { nodes = { f0 = { address = "10.0.0.30", grpc_port = 28888 } } }
    s3     = { enabled = true, nodes = { s0 = { address = "10.0.0.50", grpc_port = 28333 } } }
  }
  assert {
    condition     = output.master_peers == "10.0.0.10:9333.29333,10.0.0.11:9333.29334"
    error_message = "master addresses must carry the custom gRPC port"
  }
  assert {
    condition     = contains(output.nodes["master-m0"].argv, "-peers=${output.master_peers}") && contains(output.nodes["volume-v0"].argv, "-mserver=${output.master_peers}") && contains(output.nodes["filer-f0"].argv, "-master=${output.master_peers}")
    error_message = "master, volume and filer must dial the masters' gRPC ports"
  }
  assert {
    condition     = contains(output.nodes["s3-s0"].argv, "-filer=10.0.0.30:8888.28888")
    error_message = "S3 must dial the filer's gRPC port"
  }
  assert {
    condition     = contains(output.nodes["s3-s0"].argv, "-port.grpc=28333")
    error_message = "the S3 gRPC port must be passed to weed s3"
  }
}

run "grpc_port_zero_is_the_automatic_port" {
  command = plan
  variables {
    master = {
      grpc_port = 29333
      nodes     = { m0 = { address = "10.0.0.10", grpc_port = 0 } }
    }
    volume = { nodes = { v0 = { address = "10.0.0.20" } } }
    filer  = { nodes = { f0 = { address = "10.0.0.30", grpc_port = 0 } } }
    s3     = { enabled = true, nodes = { s0 = { address = "10.0.0.50" } } }
  }
  assert {
    condition     = output.master_peers == "10.0.0.10:9333" && contains(output.nodes["s3-s0"].argv, "-filer=10.0.0.30:8888")
    error_message = "an address must not carry gRPC port 0"
  }
}
