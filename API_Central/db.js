
const { DatabaseSync } = require("node:sqlite");
const path = require("node:path");

// Indicamos donde se encuentra la base de datos de Central.
// En local utilizamos la copia y en Docker usaremos el volumen compartido.
const rutaBD = process.env.DB_PATH ||
    path.resolve(__dirname, "..", "wm_central_revision.db");

// Abrimos SQLite en modo lectura para no modificar los datos de Central.
function consultar(sql) {

    const db = new DatabaseSync(rutaBD, {
        readOnly: true,
        timeout: 5000
    });

    try {
        // Preparamos la consulta y obtenemos todas las filas.
        const sentencia = db.prepare(sql);
        return sentencia.all();

    } finally {
        // Cerramos la base de datos incluso si ocurre un error.
        db.close();
    }
}

module.exports = { consultar };
