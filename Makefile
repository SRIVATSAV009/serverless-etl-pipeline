.PHONY: test lint deploy-lambda package-lambda clean

LAMBDA_DIR   := src/lambda
PACKAGE_FILE := lambda_package.zip
FUNCTION_NAME := etl-$(ENVIRONMENT)-etl-trigger

test:
	pytest tests/ -v --cov=$(LAMBDA_DIR) --cov-report=term-missing

lint:
	ruff check $(LAMBDA_DIR) tests/

package-lambda:
	cd $(LAMBDA_DIR) && zip -r ../../$(PACKAGE_FILE) . -x "*.pyc" -x "__pycache__/*"

deploy-lambda: package-lambda
	aws lambda update-function-code \
	  --function-name $(FUNCTION_NAME) \
	  --zip-file fileb://$(PACKAGE_FILE)

clean:
	rm -f $(PACKAGE_FILE)
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -name "*.pyc" -delete

tf-plan:
	cd infrastructure/terraform && terraform plan -var="environment=$(ENVIRONMENT)"

tf-apply:
	cd infrastructure/terraform && terraform apply -var="environment=$(ENVIRONMENT)"
