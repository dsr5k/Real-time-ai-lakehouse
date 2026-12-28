terraform {
  required_version = ">= 1.6"
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "2.5.3"
    }
  }
}

variable "api_port" {
  type    = number
  default = 8080
  validation {
    condition     = var.api_port >= 1 && var.api_port <= 65535 && floor(var.api_port) == var.api_port
    error_message = "Use an integer port between 1 and 65535."
  }
}

resource "local_file" "prometheus" {
  filename        = "${path.module}/../../observability/prometheus.yml"
  file_permission = "0644"
  content = yamlencode({
    scrape_configs = [{
      job_name        = "rides"
      scrape_interval = "15s"
      static_configs  = [{ targets = ["127.0.0.1:${var.api_port}"] }]
    }]
  })
}
