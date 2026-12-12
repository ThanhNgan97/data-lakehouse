FROM python:3.12-slim
WORKDIR /app
COPY mock-apis/report_demo/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY backend/student_report.py .
COPY mock-apis/report_demo/main.py mock-apis/report_demo/index.html ./
USER 10001
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
