# ============================================================
# Karpenter — IAM, SQS, and EventBridge Configuration
# ============================================================
# Karpenter replaces Cluster Autoscaler. It provisions EC2 nodes
# directly via the EC2 API and handles spot interruption via SQS.
#
# Architecture:
#   Karpenter Controller (pod) → IRSA role → EC2/SQS/IAM APIs
#   EC2 nodes → Node IAM role → EKS + ECR + SSM
#   EventBridge → SQS → Karpenter (spot interruption handling)

locals {
  karpenter_namespace      = "karpenter"
  karpenter_service_account = "karpenter"
  cluster_name             = "payment-platform"
}

# ============================================================
# Karpenter Controller IAM Role (IRSA — IAM Roles for Service Accounts)
# ============================================================

data "aws_iam_policy_document" "karpenter_controller_assume_role" {
  statement {
    sid     = "KarpenterControllerAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [module.eks.oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${module.eks.oidc_provider}:sub"
      values   = ["system:serviceaccount:${local.karpenter_namespace}:${local.karpenter_service_account}"]
    }

    condition {
      test     = "StringEquals"
      variable = "${module.eks.oidc_provider}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "karpenter_controller" {
  name               = "KarpenterController-${local.cluster_name}"
  assume_role_policy = data.aws_iam_policy_document.karpenter_controller_assume_role.json

  tags = {
    Name        = "KarpenterController-${local.cluster_name}"
    Component   = "karpenter"
    Environment = var.environment
  }
}

# ============================================================
# Karpenter Controller IAM Policy
# Permissions: EC2 node provisioning, SQS interruption queue,
# IAM pass role for node instance profile
# ============================================================

data "aws_iam_policy_document" "karpenter_controller" {
  # EC2 permissions for node provisioning
  statement {
    sid    = "AllowEC2NodeProvisioning"
    effect = "Allow"
    actions = [
      "ec2:CreateFleet",
      "ec2:CreateLaunchTemplate",
      "ec2:CreateTags",
      "ec2:DeleteLaunchTemplate",
      "ec2:DescribeAvailabilityZones",
      "ec2:DescribeImages",
      "ec2:DescribeInstances",
      "ec2:DescribeInstanceTypeOfferings",
      "ec2:DescribeInstanceTypes",
      "ec2:DescribeLaunchTemplates",
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSpotPriceHistory",
      "ec2:DescribeSubnets",
      "ec2:RunInstances",
      "ec2:TerminateInstances",
    ]
    resources = ["*"]
  }

  # Restrict CreateTags/RunInstances to tagged resources
  statement {
    sid    = "AllowTaggedEC2Actions"
    effect = "Allow"
    actions = [
      "ec2:TerminateInstances",
    ]
    resources = ["*"]
    condition {
      test     = "StringLike"
      variable = "ec2:ResourceTag/karpenter.sh/nodepool"
      values   = ["*"]
    }
  }

  # SQS permissions for spot interruption queue
  statement {
    sid    = "AllowSQSInterruptionQueue"
    effect = "Allow"
    actions = [
      "sqs:DeleteMessage",
      "sqs:GetQueueAttributes",
      "sqs:GetQueueUrl",
      "sqs:ReceiveMessage",
    ]
    resources = [aws_sqs_queue.karpenter_interruption.arn]
  }

  # IAM: pass the node role to EC2 instances
  statement {
    sid    = "AllowPassRoleToEC2"
    effect = "Allow"
    actions = ["iam:PassRole"]
    resources = [aws_iam_role.karpenter_node.arn]
  }

  # Allow Karpenter to get instance profiles
  statement {
    sid    = "AllowInstanceProfileActions"
    effect = "Allow"
    actions = [
      "iam:GetInstanceProfile",
    ]
    resources = [aws_iam_instance_profile.karpenter_node.arn]
  }

  # EKS: describe cluster for node bootstrapping
  statement {
    sid    = "AllowEKSDescribeCluster"
    effect = "Allow"
    actions = ["eks:DescribeCluster"]
    resources = ["arn:aws:eks:${var.aws_region}:${data.aws_caller_identity.current.account_id}:cluster/${local.cluster_name}"]
  }

  # Pricing API: no resource restriction (global endpoint)
  statement {
    sid    = "AllowPricingAPI"
    effect = "Allow"
    actions = ["pricing:GetProducts"]
    resources = ["*"]
  }

  # SSM: read EKS-optimized AMI IDs
  statement {
    sid    = "AllowSSMReadAMI"
    effect = "Allow"
    actions = ["ssm:GetParameter"]
    resources = ["arn:aws:ssm:*::parameter/aws/service/eks/optimized-ami/*"]
  }
}

resource "aws_iam_policy" "karpenter_controller" {
  name        = "KarpenterControllerPolicy-${local.cluster_name}"
  description = "Karpenter controller permissions for node provisioning and spot interruption"
  policy      = data.aws_iam_policy_document.karpenter_controller.json

  tags = {
    Name      = "KarpenterControllerPolicy-${local.cluster_name}"
    Component = "karpenter"
  }
}

resource "aws_iam_role_policy_attachment" "karpenter_controller" {
  role       = aws_iam_role.karpenter_controller.name
  policy_arn = aws_iam_policy.karpenter_controller.arn
}

# ============================================================
# Karpenter Node IAM Role
# EC2 nodes provisioned by Karpenter assume this role.
# Required policies for EKS worker nodes.
# ============================================================

data "aws_iam_policy_document" "karpenter_node_assume_role" {
  statement {
    sid     = "EC2AssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "karpenter_node" {
  name               = "KarpenterNodeRole-${local.cluster_name}"
  assume_role_policy = data.aws_iam_policy_document.karpenter_node_assume_role.json

  tags = {
    Name        = "KarpenterNodeRole-${local.cluster_name}"
    Component   = "karpenter"
    Environment = var.environment
  }
}

# Required AWS managed policies for EKS worker nodes
resource "aws_iam_role_policy_attachment" "karpenter_node_worker" {
  role       = aws_iam_role.karpenter_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy"
}

resource "aws_iam_role_policy_attachment" "karpenter_node_cni" {
  role       = aws_iam_role.karpenter_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy"
}

resource "aws_iam_role_policy_attachment" "karpenter_node_ecr" {
  role       = aws_iam_role.karpenter_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

# SSM: allows Systems Manager Session Manager access to nodes (no bastion required)
resource "aws_iam_role_policy_attachment" "karpenter_node_ssm" {
  role       = aws_iam_role.karpenter_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# Instance profile — EC2 nodes use this to assume the node role
resource "aws_iam_instance_profile" "karpenter_node" {
  name = "KarpenterNodeInstanceProfile"
  role = aws_iam_role.karpenter_node.name

  tags = {
    Name      = "KarpenterNodeInstanceProfile"
    Component = "karpenter"
  }
}

# ============================================================
# Spot Interruption Handling — SQS Queue
# Karpenter polls this queue and gracefully drains nodes
# before AWS reclaims spot instances (2-minute warning).
# ============================================================

resource "aws_sqs_queue" "karpenter_interruption" {
  name                      = "karpenter-interruption-${local.cluster_name}"
  message_retention_seconds = 300  # 5 minutes — messages are processed quickly
  sqs_managed_sse_enabled   = true # Server-side encryption

  tags = {
    Name      = "karpenter-interruption-${local.cluster_name}"
    Component = "karpenter"
  }
}

# Queue policy: allow EventBridge to publish interruption events
data "aws_iam_policy_document" "karpenter_interruption_queue" {
  statement {
    sid    = "AllowEventBridgePublish"
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com", "sqs.amazonaws.com"]
    }
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.karpenter_interruption.arn]
  }
}

resource "aws_sqs_queue_policy" "karpenter_interruption" {
  queue_url = aws_sqs_queue.karpenter_interruption.url
  policy    = data.aws_iam_policy_document.karpenter_interruption_queue.json
}

# ============================================================
# EventBridge Rules → SQS
# These events give Karpenter advance notice to drain nodes.
# ============================================================

# EC2 Spot Instance Interruption Warning (2-minute advance notice)
resource "aws_cloudwatch_event_rule" "spot_interruption" {
  name        = "karpenter-spot-interruption-${local.cluster_name}"
  description = "Capture EC2 spot interruption warnings for Karpenter"

  event_pattern = jsonencode({
    source      = ["aws.ec2"]
    detail-type = ["EC2 Spot Instance Interruption Warning"]
  })

  tags = {
    Name      = "karpenter-spot-interruption-${local.cluster_name}"
    Component = "karpenter"
  }
}

resource "aws_cloudwatch_event_target" "spot_interruption" {
  rule      = aws_cloudwatch_event_rule.spot_interruption.name
  target_id = "KarpenterInterruptionQueue"
  arn       = aws_sqs_queue.karpenter_interruption.arn
}

# AWS Health Scheduled Change Events (maintenance, retirement)
resource "aws_cloudwatch_event_rule" "scheduled_change" {
  name        = "karpenter-scheduled-change-${local.cluster_name}"
  description = "Capture AWS Health scheduled change events for Karpenter"

  event_pattern = jsonencode({
    source      = ["aws.health"]
    detail-type = ["AWS Health Event"]
    detail = {
      service  = ["EC2"]
      eventTypeCategory = ["scheduledChange"]
    }
  })

  tags = {
    Name      = "karpenter-scheduled-change-${local.cluster_name}"
    Component = "karpenter"
  }
}

resource "aws_cloudwatch_event_target" "scheduled_change" {
  rule      = aws_cloudwatch_event_rule.scheduled_change.name
  target_id = "KarpenterInterruptionQueueScheduled"
  arn       = aws_sqs_queue.karpenter_interruption.arn
}

# EC2 Instance State Change Notification (for rebalance recommendations)
resource "aws_cloudwatch_event_rule" "instance_rebalance" {
  name        = "karpenter-instance-rebalance-${local.cluster_name}"
  description = "Capture EC2 rebalance recommendations for Karpenter"

  event_pattern = jsonencode({
    source      = ["aws.ec2"]
    detail-type = ["EC2 Instance Rebalance Recommendation"]
  })

  tags = {
    Name      = "karpenter-instance-rebalance-${local.cluster_name}"
    Component = "karpenter"
  }
}

resource "aws_cloudwatch_event_target" "instance_rebalance" {
  rule      = aws_cloudwatch_event_rule.instance_rebalance.name
  target_id = "KarpenterInterruptionQueueRebalance"
  arn       = aws_sqs_queue.karpenter_interruption.arn
}

# EC2 Instance State-change Notification
resource "aws_cloudwatch_event_rule" "instance_state_change" {
  name        = "karpenter-instance-state-change-${local.cluster_name}"
  description = "Capture EC2 instance state changes for Karpenter"

  event_pattern = jsonencode({
    source      = ["aws.ec2"]
    detail-type = ["EC2 Instance State-change Notification"]
  })

  tags = {
    Name      = "karpenter-instance-state-change-${local.cluster_name}"
    Component = "karpenter"
  }
}

resource "aws_cloudwatch_event_target" "instance_state_change" {
  rule      = aws_cloudwatch_event_rule.instance_state_change.name
  target_id = "KarpenterInterruptionQueueStateChange"
  arn       = aws_sqs_queue.karpenter_interruption.arn
}

# ============================================================
# Tag Subnets for Karpenter Discovery
# Karpenter uses tags to discover subnets and security groups.
# The EC2NodeClass subnetSelectorTerms/securityGroupSelectorTerms
# rely on these tags being present.
# ============================================================

resource "aws_ec2_tag" "private_subnet_karpenter_a" {
  resource_id = module.vpc.private_subnets[0]
  key         = "karpenter.sh/discovery"
  value       = local.cluster_name
}

resource "aws_ec2_tag" "private_subnet_karpenter_b" {
  resource_id = module.vpc.private_subnets[1]
  key         = "karpenter.sh/discovery"
  value       = local.cluster_name
}

resource "aws_ec2_tag" "private_subnet_karpenter_c" {
  resource_id = module.vpc.private_subnets[2]
  key         = "karpenter.sh/discovery"
  value       = local.cluster_name
}

resource "aws_ec2_tag" "private_subnet_type_a" {
  resource_id = module.vpc.private_subnets[0]
  key         = "Type"
  value       = "private"
}

resource "aws_ec2_tag" "private_subnet_type_b" {
  resource_id = module.vpc.private_subnets[1]
  key         = "Type"
  value       = "private"
}

resource "aws_ec2_tag" "private_subnet_type_c" {
  resource_id = module.vpc.private_subnets[2]
  key         = "Type"
  value       = "private"
}

# Tag worker node security group for Karpenter discovery
resource "aws_ec2_tag" "node_sg_karpenter" {
  resource_id = module.eks.node_security_group_id
  key         = "karpenter.sh/discovery"
  value       = local.cluster_name
}

# ============================================================
# Outputs
# ============================================================

output "karpenter_controller_role_arn" {
  description = "ARN of the Karpenter controller IAM role (set in Helm values)"
  value       = aws_iam_role.karpenter_controller.arn
}

output "karpenter_node_role_arn" {
  description = "ARN of the Karpenter node IAM role"
  value       = aws_iam_role.karpenter_node.arn
}

output "karpenter_interruption_queue_url" {
  description = "SQS queue URL for Karpenter spot interruption (set in Helm values)"
  value       = aws_sqs_queue.karpenter_interruption.url
}

output "karpenter_interruption_queue_arn" {
  description = "SQS queue ARN for Karpenter spot interruption"
  value       = aws_sqs_queue.karpenter_interruption.arn
}
