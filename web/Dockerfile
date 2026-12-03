FROM node:22-alpine AS builder

WORKDIR /app

COPY package.json package-lock.json ./

RUN npm ci

COPY . .

ARG VITE_EVALUATOR_MODE=true
ENV VITE_EVALUATOR_MODE=${VITE_EVALUATOR_MODE}

RUN npm run build


FROM nginx:1.27-alpine AS runtime

COPY nginx.conf \
    /etc/nginx/conf.d/default.conf

COPY --from=builder /app/dist \
    /usr/share/nginx/html

EXPOSE 8080

HEALTHCHECK \
    --interval=10s \
    --timeout=3s \
    --start-period=5s \
    --retries=5 \
    CMD wget -q -O /dev/null \
        http://127.0.0.1:8080/ || exit 1
