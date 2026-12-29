$body = @{
  type = "echo"
  payload = @{ message = "hello from PowerShell" }
  priority = "high"
  max_attempts = 3
} | ConvertTo-Json -Depth 5

Invoke-RestMethod -Method Post -Uri "http://localhost:8080/jobs" -ContentType "application/json" -Body $body
