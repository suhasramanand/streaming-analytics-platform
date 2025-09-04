FROM apache/spark:3.5.0

WORKDIR /opt/spark

# Install Python dependencies
RUN apt-get update && apt-get install -y \
    python3-pip \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# Copy Spark configuration
COPY spark-defaults.conf /opt/spark/conf/

# Copy application code
COPY streaming_job.py /opt/spark/apps/

# Create necessary directories
RUN mkdir -p /tmp/checkpoint /tmp/spark-events

# Expose ports
EXPOSE 4040 7077 8080 9090

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8080/ || exit 1

# Default command
CMD ["spark-submit", "--class", "org.apache.spark.sql.streaming.StreamingAnalytics", "/opt/spark/apps/streaming_job.py"]
