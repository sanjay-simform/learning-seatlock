FROM rabbitmq:4.2.9-management-alpine
ADD --checksum=sha256:f168b2c09810cde3726961d31f38e3408e6a7fbff3929908d6f962061d8e70a1 \
  https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.2.0/rabbitmq_delayed_message_exchange-4.2.0.ez \
  /plugins/
RUN chown rabbitmq:rabbitmq /plugins/rabbitmq_delayed_message_exchange-*.ez \
 && rabbitmq-plugins enable --offline rabbitmq_delayed_message_exchange
