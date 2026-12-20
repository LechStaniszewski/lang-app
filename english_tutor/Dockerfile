ARG BUILD_FROM=ghcr.io/home-assistant/base-python:3.13-alpine3.22
FROM ${BUILD_FROM}

WORKDIR /app

RUN apk add --no-cache openssh-client-default

COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

COPY main.py .
COPY translations/ui.json ./translations/ui.json
COPY translations/learning_content.json ./translations/learning_content.json
COPY translations/vocabulary_test_content.json ./translations/vocabulary_test_content.json
COPY tutor_tunnel.sh /usr/local/bin/tutor_tunnel.sh
COPY run.sh /run.sh
RUN chmod a+x /run.sh /usr/local/bin/tutor_tunnel.sh

CMD [ "/run.sh" ]
