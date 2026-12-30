FROM node:22-alpine AS build
WORKDIR /web
COPY serving/web/package*.json ./
RUN npm ci
COPY serving/web/index.html serving/web/vite.config.ts ./
COPY serving/web/public/ ./public/
COPY serving/web/src/ ./src/
ARG VITE_API_BASE_URL
RUN npm run build

FROM nginx:alpine
COPY serving/web/nginx.conf /etc/nginx/conf.d/default.conf
COPY serving/web/docker-entrypoint.sh /docker-entrypoint.d/40-runtime-config.sh
RUN chmod 755 /docker-entrypoint.d/40-runtime-config.sh
COPY --from=build /web/dist /usr/share/nginx/html
EXPOSE 5173
