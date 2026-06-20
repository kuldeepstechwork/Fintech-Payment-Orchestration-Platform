output "eks_cluster_endpoint" {
  value = module.eks.cluster_endpoint
}

output "aurora_payment_endpoint" {
  value = module.aurora_payment.cluster_endpoint
}

output "redis_endpoint" {
  value = aws_elasticache_replication_group.redis.primary_endpoint_address
}

output "kafka_bootstrap_brokers_tls" {
  value = aws_msk_cluster.kafka.bootstrap_brokers_tls
}
