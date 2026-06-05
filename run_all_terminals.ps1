$projPath = "g:\Task 1 big data analytics\fraud-kafka"

Start-Process powershell -ArgumentList "-NoExit", "-Command", "Write-Host 'ATM PRODUCER' -ForegroundColor Cyan; `"$projPath\atm_producer.bat`"" -WindowStyle Normal

Start-Process powershell -ArgumentList "-NoExit", "-Command", "Write-Host 'ONLINE PRODUCER' -ForegroundColor Cyan; `"$projPath\online_producer.bat`"" -WindowStyle Normal

Start-Process powershell -ArgumentList "-NoExit", "-Command", "Write-Host 'FRAUD CONSUMER' -ForegroundColor Yellow; `"$projPath\fraud_consumer.bat`"" -WindowStyle Normal

Start-Process powershell -ArgumentList "-NoExit", "-Command", "Write-Host 'LOGGER CONSUMER' -ForegroundColor Green; `"$projPath\logger_consumer.bat`"" -WindowStyle Normal

Start-Process powershell -ArgumentList "-NoExit", "-Command", "Write-Host 'ANALYTICS CONSUMER' -ForegroundColor Magenta; `"$projPath\analytics_consumer.bat`"" -WindowStyle Normal

Start-Process powershell -ArgumentList "-NoExit", "-Command", "Write-Host 'ALERT CONSUMER' -ForegroundColor Red; `"$projPath\alert_consumer.bat`"" -WindowStyle Normal

Write-Host "6 windows launched!" -ForegroundColor Cyan
