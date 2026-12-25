# The unit runs with ProtectSystem=strict, so the index dir has to be writable.
#   cd terraform/modules/core && tofu test

variables {
  weed_binary = "/usr/bin/weed"
}

run "idx_dir_is_writable" {
  command = plan
  variables {
    master = { nodes = { m0 = { address = "10.0.0.10" } } }
    filer  = { enabled = false }
    volume = {
      idx_dir = "/ssd/idx"
      nodes = {
        v0 = { address = "10.0.0.20" }
        v1 = { address = "10.0.0.21", idx_dir = "/nvme/idx" }
        v2 = { address = "10.0.0.22", idx_dir = "/data" }
      }
    }
  }
  assert {
    condition     = strcontains(output.nodes["volume-v0"].systemd_unit, "ReadWritePaths=/ssd/idx") && strcontains(output.nodes["volume-v0"].systemd_unit, "RequiresMountsFor=/ssd/idx")
    error_message = "the unit must be able to write the tier's idx_dir"
  }
  assert {
    condition     = strcontains(output.nodes["volume-v1"].systemd_unit, "ReadWritePaths=/nvme/idx") && !strcontains(output.nodes["volume-v1"].systemd_unit, "/ssd/idx")
    error_message = "a node's idx_dir wins over the tier's"
  }
  assert {
    condition     = strcontains(output.nodes["volume-v0"].cloud_init, "install -d -o seaweedfs -g seaweedfs /ssd/idx")
    error_message = "cloud-init must create idx_dir owned by the service user"
  }
  assert {
    condition     = tolist(output.nodes["volume-v2"].data_dirs) == tolist(["/data"])
    error_message = "an idx_dir that is a data dir is listed once"
  }
}
