FROM node:22-alpine

WORKDIR /usr/src/app

COPY package*.json ./
RUN npm ci --omit=dev

COPY index.js LICENSE ./
COPY src ./src

USER node
EXPOSE 8080
CMD [ "node", "index.js" ]
