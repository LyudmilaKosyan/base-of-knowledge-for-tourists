FROM python:3.14-slim
ENV TZ=Europe/Moscow
WORKDIR /app
RUN pip3 install openai==2.9.0 httpx[socks] --break-system-packages --root-user-action=ignore
COPY openaiUpload.py .
COPY data-files/ ./data-files/
COPY data-files-support/ ./data-files-support/
COPY data-files-xtravel-B2B/ ./data-files-xtravel-B2B/
COPY data-files-xtravel-B2C/ ./data-files-xtravel-B2C/
CMD ["python3", "openaiUpload.py"]
