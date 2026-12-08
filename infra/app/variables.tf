variable "partitioned_replicas" {
  description = "Replicas of the partitioned consumers; there are 6 partitions."
  type        = map(number)
  default     = { validator = 2, loader = 2, scorer = 2 }

  validation {
    condition = (
      length(setsubtract(keys(var.partitioned_replicas), ["validator", "loader", "scorer"])) == 0
      && alltrue([for n in values(var.partitioned_replicas) : n >= 1 && n <= 6])
    )
    error_message = "Keys are validator, loader or scorer; each count is 1 to 6."
  }
}

variable "serve_replicas" {
  description = "Bounds of the serve autoscaler."
  type        = object({ min = number, max = number })
  default     = { min = 2, max = 4 }
}

variable "webhook_replicas" {
  type    = number
  default = 2
}
