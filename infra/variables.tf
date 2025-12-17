variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

variable "key_name" {
  type        = string
  description = "Name of an existing AWS EC2 key pair (for SSH)"
}

variable "repo_url" {
  type        = string
  description = "Git repo URL that contains docker-compose.yaml in the root (or adjust user_data path)"
}

variable "allowed_ssh_cidr" {
  type    = string
  default = "0.0.0.0/0"
}
