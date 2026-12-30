.DEFAULT_GOAL := test
-include .aws-local.mk
PY := .venv/bin/python
REGION ?= ap-southeast-1
export AWS_PROFILE EXPECTED_ACCOUNT REGION
AWS := aws --no-cli-pager --region $(REGION) $(if $(AWS_PROFILE),--profile "$(AWS_PROFILE)")
SPARK_STACK ?= spark-app-dev
STACK ?= optima-mwaa-dev
DEPLOY = $(PY) -B scripts/deploy.py --region $(REGION) --stack $(STACK) --spark-stack $(SPARK_STACK)

.PHONY: aws-login aws-check spark-status test setup lint package deploy update-code spark-infra check-data

aws-login:
	aws login --profile "$(or $(AWS_PROFILE),default)"
	@python3 -B scripts/aws_session.py

aws-check:
	@python3 -B scripts/aws_session.py

spark-status: aws-check
	$(AWS) cloudformation describe-stacks --stack-name $(SPARK_STACK) --query 'Stacks[0].StackStatus' --output text

test:
	bash scripts/test.sh

setup:
	uv venv --allow-existing --python 3.12 .venv
	uv pip install --python $(PY) -r requirements-dev.txt

lint:
	sam validate --lint --region $(REGION) -t infra/foundation.yml
	sam validate --lint --region $(REGION) -t infra/mwaa.yml

dist/python38.tar.gz: scripts/runtime.sh infra/emr-requirements.txt
	bash scripts/runtime.sh

package: dist/python38.tar.gz
	$(PY) -B scripts/package.py

# Optional for a fresh account without the existing spark-app stack.
spark-infra: aws-check
	$(AWS) cloudformation deploy --stack-name $(SPARK_STACK) --template-file ../spark-app/infra/template.yaml --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset

deploy: aws-check test dist/python38.tar.gz
	$(DEPLOY)

update-code: aws-check test dist/python38.tar.gz
	$(DEPLOY) --dags-only

check-data:
	$(DEPLOY) --check-data
