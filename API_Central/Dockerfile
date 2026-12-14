
# Utilizamos Node.js 26, igual que en nuestro entorno local.
FROM node:26-bookworm-slim

# Creamos la carpeta de trabajo de la API.
WORKDIR /app

# Copiamos primero los archivos de dependencias.
COPY package.json package-lock.json ./

# Instalamos solo las dependencias necesarias.
RUN npm ci --omit=dev

# Copiamos los archivos de nuestra API REST.
COPY server.js db.js ./
COPY panel.js ./

# Configuramos el puerto y la ruta de SQLite.
ENV PORT=8080
ENV DB_PATH=/data/wm_central.db

# Indicamos el puerto que utiliza el servidor REST.
EXPOSE 8080

# Iniciamos API_Central al arrancar el contenedor.
CMD ["node", "server.js"]
