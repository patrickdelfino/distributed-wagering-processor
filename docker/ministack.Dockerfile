FROM python:3.12-slim
RUN pip install --no-cache-dir ministack==1.5.18
EXPOSE 4566
CMD ["ministack"]
