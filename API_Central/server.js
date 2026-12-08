
const express = require("express");

// Creamos la aplicacion que atendera las peticiones REST.
const app = express();

// Utilizamos el puerto indicado en las variables de entorno.
// Si no se indica ninguno, utilizamos el 8080.
const puerto = Number(process.env.PORT || 8080);

// Evitamos mostrar informacion innecesaria sobre el servidor.
app.disable("x-powered-by");

// Permitimos recibir peticiones con datos en formato JSON.
app.use(express.json({ limit: "16kb" }));

// Endpoint para comprobar que API_Central funciona correctamente.
app.get("/api/health", (req, res) => {

    res.status(200).json({
        servicio: "API_Central",
        estado: "OK"
    });

});

// Si el cliente solicita una ruta que no existe, devolvemos un error.
app.use((req, res) => {

    res.status(404).json({
        error: "Ruta no encontrada"
    });

});

// Iniciamos el servidor REST para atender las peticiones HTTP.
app.listen(puerto, "0.0.0.0", () => {

    console.log("API_Central iniciada en el puerto " + puerto);

});
