# Applies k8s/ (still the only place manifests live) with the scaling knobs on top.

terraform {
  required_version = ">= 1.6"
  required_providers {
    # Third-party provider: it runs kustomize and tracks every object in state.
    kustomization = {
      source  = "kbst/kustomization"
      version = "0.9.8"
    }
  }
}

data "terraform_remote_state" "cluster" {
  backend = "local"
  config  = { path = "${path.module}/../cluster/terraform.tfstate" }
}

provider "kustomization" {
  kubeconfig_path = "~/.kube/config"
  context         = data.terraform_remote_state.cluster.outputs.context
}

data "kustomization_overlay" "labsense" {
  resources = ["../../k8s"]

  # The image tag never changes, so this annotation is what rolls the pods (and
  # re-runs the init Job) after a code change.
  patches {
    patch = jsonencode([{
      op    = "add"
      path  = "/spec/template/metadata/annotations"
      value = { "labsense/source-hash" = data.terraform_remote_state.cluster.outputs.source_hash }
    }])
    target {
      kind = "Deployment|StatefulSet"
      name = "mlflow|flows|validator|loader|serve|scorer|webhook|streamer"
    }
  }

  # A Job template has no metadata block to add to, hence a merge patch.
  patches {
    patch = yamlencode({
      apiVersion = "batch/v1"
      kind       = "Job"
      metadata   = { name = "init" }
      spec = { template = { metadata = { annotations = {
        "labsense/source-hash" = data.terraform_remote_state.cluster.outputs.source_hash
      } } } }
    })
    target {
      kind = "Job"
      name = "init"
    }
  }

  # Replica count and LABSENSE_REPLICAS must agree: they decide partition ownership.
  dynamic "patches" {
    for_each = var.partitioned_replicas
    content {
      patch = yamlencode({
        apiVersion = "apps/v1"
        kind       = "StatefulSet"
        metadata   = { name = patches.key }
        spec = {
          replicas = patches.value
          template = { spec = { containers = [{
            name = patches.key
            env  = [{ name = "LABSENSE_REPLICAS", value = tostring(patches.value) }]
          }] } }
        }
      })
      target {
        kind = "StatefulSet"
        name = patches.key
      }
    }
  }

  patches {
    patch = yamlencode({
      apiVersion = "autoscaling/v2"
      kind       = "HorizontalPodAutoscaler"
      metadata   = { name = "serve" }
      spec       = { minReplicas = var.serve_replicas.min, maxReplicas = var.serve_replicas.max }
    })
    target {
      kind = "HorizontalPodAutoscaler"
      name = "serve"
    }
  }

  replicas {
    name  = "webhook"
    count = var.webhook_replicas
  }
}

# Three phases, as the provider documents: namespaces and CRDs, then everything
# else, then admission webhooks.
resource "kustomization_resource" "first" {
  for_each = data.kustomization_overlay.labsense.ids_prio[0]
  manifest = data.kustomization_overlay.labsense.manifests[each.value]
}

resource "kustomization_resource" "main" {
  for_each = data.kustomization_overlay.labsense.ids_prio[1]
  manifest = (
    strcontains(each.value, "/Secret/")
    ? sensitive(data.kustomization_overlay.labsense.manifests[each.value])
    : data.kustomization_overlay.labsense.manifests[each.value]
  )
  depends_on = [kustomization_resource.first]
}

resource "kustomization_resource" "last" {
  for_each   = data.kustomization_overlay.labsense.ids_prio[2]
  manifest   = data.kustomization_overlay.labsense.manifests[each.value]
  depends_on = [kustomization_resource.main]
}
