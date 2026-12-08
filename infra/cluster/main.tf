
terraform {
  required_version = ">= 1.6"
}

variable "cluster" {
  type    = string
  default = "labsense"
}

variable "k3s_image" {
  type    = string
  default = "rancher/k3s:v1.37.3-k3s1"
}

variable "http_port" {
  type    = number
  default = 8080
}

locals {
  root = "${path.module}/../.."
  sources = sort(setunion(
    ["Dockerfile", "pyproject.toml", "uv.lock", "data/mote_locs.txt"],
    fileset(local.root, "labsense/**/*.py"),
    fileset(local.root, "{libs,services}/**/{*.py,pyproject.toml,Dockerfile}"),
    fileset(local.root, "scenarios/*.yaml"),
    fileset(local.root, "data/splits/*"),
  ))
  source_hash = sha1(join("", [for f in local.sources : filesha1("${local.root}/${f}")]))
}

resource "terraform_data" "cluster" {
  input            = var.cluster
  triggers_replace = [var.cluster, var.k3s_image, var.http_port]

  provisioner "local-exec" {
    command = "k3d cluster create ${var.cluster} --image ${var.k3s_image} -p ${var.http_port}:80@loadbalancer --wait"
  }

  provisioner "local-exec" {
    when    = destroy
    command = "k3d cluster delete ${self.input}"
  }
}

resource "terraform_data" "images" {
  triggers_replace = [local.source_hash, terraform_data.cluster.id]

  provisioner "local-exec" {
    working_dir = local.root
    command     = <<-EOT
      set -e
      docker build -t labsense:local .
      docker build --target mlflow-server -t labsense-mlflow:local .
      images="labsense:local labsense-mlflow:local"
      for f in services/*/Dockerfile; do
        name=$(basename "$(dirname "$f")")
        docker build -f "$f" -t "labsense-$name:local" .
        images="$images labsense-$name:local"
      done
      k3d image import $images -c ${var.cluster}
    EOT
  }
}

output "context" {
  value = "k3d-${terraform_data.cluster.output}"
}

output "source_hash" {
  value      = local.source_hash
  depends_on = [terraform_data.images]
}
