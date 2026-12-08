
const express = require("express");
const { consultar } = require("./db");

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

// Consultamos las estaciones registradas y su estado.
app.get("/api/estaciones", (req, res) => {

    try {
        const estaciones = consultar(`
            SELECT id, ubicacion, estado, bloqueada
            FROM estaciones
            ORDER BY id
        `);

        res.status(200).json(estaciones);

    } catch (error) {
        console.error("Error al consultar estaciones:", error.message);

        res.status(503).json({
            error: "No se pueden consultar las estaciones"
        });
    }

});

// Consultamos los operarios registrados en Central.
app.get("/api/operarios", (req, res) => {

    try {
        const operarios = consultar(`
            SELECT id
            FROM operarios
            ORDER BY id
        `);

        res.status(200).json(operarios);

    } catch (error) {
        console.error("Error al consultar operarios:", error.message);

        res.status(503).json({
            error: "No se pueden consultar los operarios"
        });
    }

});

// Consultamos los riegos que estan actualmente registrados.
app.get("/api/riegos", (req, res) => {

    try {
        const riegos = consultar(`
            SELECT estacion, operario, caudal, volumen, segundos
            FROM riegos_actuales
            ORDER BY estacion
        `);

        res.status(200).json(riegos);

    } catch (error) {
        console.error("Error al consultar riegos:", error.message);

        res.status(503).json({
            error: "No se pueden consultar los riegos"
        });
    }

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
