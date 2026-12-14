# imports.tf — import blocks used on first apply to adopt resources that
# were originally created by deploy.py and deploy_sort.py.
#
# These imports completed successfully on 2026-12-14. All 24 resources
# are now tracked in terraform.tfstate. This file is kept for reference
# but the import blocks are no longer active — Terraform skips import
# blocks whose targets are already in state.
#
# DO NOT delete terraform.tfstate — it is the live record of what
# Terraform manages. It is excluded from git by .gitignore.
