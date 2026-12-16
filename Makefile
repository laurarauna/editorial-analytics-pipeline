.PHONY: demo test serve-demo clean

demo:
	PYTHONPATH=src python3 -m editorial_pipeline.orchestrator --demo --days 45 --export-dashboard

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -v

serve-demo:
	@echo "Serving interactive dashboard at http://localhost:8080 (Ctrl+C to stop)"
	python3 -m http.server 8080 --directory docs

clean:
	rm -rf data/ logs/ .pytest_cache/
