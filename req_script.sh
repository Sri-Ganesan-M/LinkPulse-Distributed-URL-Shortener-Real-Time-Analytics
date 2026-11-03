for i in {1..10}; do
    curl -s -o /dev/null -w "Request $i: %{http_code}\n" \
    -X POST http://localhost:8000/api/v1/urls/ \
    -H "Content-Type: application/json" \
    -d '{"original_url":"https://www.google.com"}'
done