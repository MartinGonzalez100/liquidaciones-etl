# Documentación Técnica: `server.js`

> **Estándar de Documentación del Proyecto (`Doc/`)**  
> Este documento establece la estructura técnica base para documentar los archivos fuente de `liquidaciones-etl`.

---

## 1. Ficha Técnica del Archivo

| Campo | Detalle |
| :--- | :--- |
| **Archivo fuente** | [`server.js`](../server.js) |
| **Ubicación en el proyecto** | Raíz del repositorio (`c:\proyecto-aud\server.js`) |
| **Rol arquitectónico** | Punto de entrada principal del backend (`main` en [`package.json`](../package.json#L5)) y servidor HTTP local |
| **Entorno de ejecución** | Node.js (CommonJS) + Express `^5.1.0` |
| **Empaquetado / Compilación** | Compilado a binario Windows x64 (`dist/aud-server.exe`) mediante `pkg` (`node18-win-x64`) |
| **Extensión del archivo** | 3.538 líneas |
| **Dependencias externas** | `express`, `multer`, `csv-parser`, módulos nativos `path` y `fs` ([`L3-L8`](../server.js#L3-L8)) |
| **Dependencias internas** | [`etl_runner.js`](../etl_runner.js) (`ejecutarProcesoETL`), [`etl_novedades_runner.js`](../etl_novedades_runner.js) (`ejecutarProcesoNovedades`) ([`L10-L11`](../server.js#L10-L11)) |

---

## 2. Objetivo

`server.js` tiene como objetivo actuar como **servidor web y API REST local** del sistema **Liquidaciones ETL**, centralizando en un único proceso Node.js la entrega de la interfaz web (`public/`), la recepción de archivos Excel cargados por el usuario, la invocación de los procesos ETL de liquidaciones y novedades, el almacenamiento y lectura de parámetros de configuración, la generación bajo demanda de planillas auxiliares en CSV, el control de acceso por roles y el apagado controlado de la aplicación de escritorio.

---

## 3. Funcionalidad General

El archivo concentra las siguientes responsabilidades operativas:

1. **Inicialización del entorno local:** Resuelve rutas absolutas basadas en el directorio de trabajo (`process.cwd()`), garantiza la existencia de las carpetas operativas del sistema y crea el archivo inicial de usuarios (`usuarios.json`) si no existe.
2. **Servidor de archivos estáticos (SPA):** Expone la carpeta `public/` en la raíz HTTP (`/`) para servir `index.html`, estilos, scripts y recursos gráficos.
3. **Recepción de archivos y orquestación ETL:** Recibe lotes `.xlsx`/`.xls` vía `multipart/form-data` (`multer`) o lee archivos ya depositados en disco, delegando la conversión, limpieza y unificación a `etl_runner.js` y `etl_novedades_runner.js`.
4. **API REST de auditoría y reportes:** Procesa en *streaming* el CSV maestro (`liquidaciones_unificadas.csv`), los CSV de novedades y los archivos auxiliares generados bajo demanda para servir consultas JSON filtradas, proyectadas y cruzadas (Liquidación Completa, Libre Disponibilidad, Guardias Críticas, Residentes, Ley 100%, Asignaciones Familiares, Acumulado/Topes y Dashboard).
5. **Administración de parámetros y caché auxiliar:** Gestiona el ABM de archivos CSV en `configuracion_parametros/` e invalida automáticamente las planillas auxiliares cacheadas al modificar cualquier parámetro.
6. **Seguridad básica y gestión de usuarios:** Autentica credenciales contra `usuarios.json` y protege la administración de cuentas mediante el rol `programador`.
7. **Control de ciclo de vida:** Enlaza el servidor en la interfaz de loopback (`127.0.0.1:3000`) y provee un endpoint de apagado limpio (`/api/shutdown`) consumido por el cliente de escritorio.

---

## 4. Entradas y Salidas

### 4.1 Entradas
- **Peticiones HTTP:** Métodos `GET`, `POST`, `PUT` y `DELETE` sobre `http://127.0.0.1:3000` (o `http://localhost:3000`).
- **Cuerpos de petición:**
  - `application/json` (hasta `50mb`, [`L47`](../server.js#L47)).
  - `application/x-www-form-urlencoded` (hasta `50mb`, [`L48`](../server.js#L48)).
  - `multipart/form-data` para subida múltiple de planillas Excel bajo los campos `excelFiles` ([`L1937`](../server.js#L1937)) y `excelFilesNovedades` ([`L2020`](../server.js#L2020)).
- **Parámetros HTTP y cabeceras:**
  - Query strings (ej. `antiguedad`, `edad_f`, `edad_m`, `fecha_calculo`, `keepExcel`).
  - Parámetros de ruta (`:tipo`, `:username`).
  - Cabecera personalizada `x-user-role` para validación de permisos administrativos ([`L3423`](../server.js#L3423)).
- **Archivos en disco (lectura):**
  - Planillas Excel en `excel-a-convertir/` y `excel-a-convertir-novedades/`.
  - Datos unificados en `csv-unidos/liquidaciones_unificadas.csv` y `csv-unidos-novedades/*.csv`.
  - Archivos de parámetros y control de lotes en `configuracion_parametros/` (`LD_config*.csv`, `GC_config*.csv`, `Asig_A3_config_agentes_base.csv`, `excel-convertidos*.csv`, `usuarios.json`).
  - Recursos estáticos del frontend en `public/`.

### 4.2 Salidas
- **Respuestas HTTP JSON:** Colecciones de registros procesados, métricas de dashboard, estados de operación (`{ success, ... }`) y respuestas de error estructuradas con códigos HTTP `200`, `400`, `401`, `403`, `404` y `500`.
- **Recursos estáticos HTTP:** Archivos HTML, JS, CSS e imágenes servidos desde `public/` ([`L46`](../server.js#L46)).
- **Archivos generados o modificados en disco:**
  - Temporales de carga en `uploads/` trasladados a `excel-a-convertir/` o `excel-a-convertir-novedades/`.
  - Planillas auxiliares en `csv-unidos/` (`AuxLDLiquidacion.csv`, `AuxLDLiquidacionCodigos.csv`, `AuxGCLiquidacion.csv`, `AuxResidentesLiquidacion.csv`, `AcApJub.csv`) y `csv-unidos-novedades/` (`AuxGcNovedades.csv`, `AuxLdNovedades.csv`, `AuxLDNovedadesPorImporte.csv`).
  - Archivos de configuración, seguimiento de lotes y usuarios en `configuracion_parametros/`.
- **Registros de consola y estado de proceso:** Trazas con prefijo `[SERVER]` en `stdout`/`stderr` y finalización controlada del proceso mediante `process.exit(0)` ([`L3518`](../server.js#L3518)).

---

## 5. Detalle Técnico Completo del Servidor

Esta sección describe íntegramente la arquitectura, configuración, middlewares, seguridad y ciclo de vida del servidor HTTP implementado en [`server.js`](../server.js).

### 5.1 Dependencias e Importaciones ([`L3-L11`](../server.js#L3-L11))

| Módulo / Archivo | Tipo | Uso en el servidor | Referencia |
| :--- | :--- | :--- | :--- |
| `express` (`^5.1.0`) | Dependencia NPM | Framework HTTP, enrutamiento REST, servicio de estáticos y parseo de cuerpos | [`L3`](../server.js#L3) |
| `multer` (`^2.0.2`) | Dependencia NPM | Middleware de recepción de archivos `multipart/form-data` en disco temporal | [`L4`](../server.js#L4) |
| `path` | Nativo Node.js | Construcción portable de rutas de archivos y directorios en Windows | [`L5`](../server.js#L5) |
| `fs` | Nativo Node.js | Creación de carpetas, lectura/escritura síncrona, streams de lectura/escritura y borrado de archivos | [`L6`](../server.js#L6) |
| `csv-parser` (`^3.2.0`) | Dependencia NPM | Transformación en streaming de archivos CSV a objetos JavaScript por fila | [`L8`](../server.js#L8) |
| `./etl_runner` | Módulo local | Importa `ejecutarProcesoETL` para el pipeline de liquidaciones | [`L10`](../server.js#L10) |
| `./etl_novedades_runner` | Módulo local | Importa `ejecutarProcesoNovedades` para el pipeline de novedades | [`L11`](../server.js#L11) |

### 5.2 Instanciación de Express y Constantes de Entorno ([`L13-L30`](../server.js#L13-L30), [`L53-L87`](../server.js#L53-L87), [`L3339`](../server.js#L3339))

- **Instancia y puerto ([`L13-L14`](../server.js#L13-L14)):** Se inicializa la aplicación con `const app = express()` y se fija el puerto en `const PORT = 3000` (sin lectura de `process.env.PORT`, manteniendo un puerto determinista para el lanzador de escritorio).
- **Resolución de rutas con `process.cwd()` ([`L15-L30`](../server.js#L15-L30), [`L46`](../server.js#L46)):** Todas las rutas de directorios y archivos de datos se resuelven relativas a `process.cwd()` en lugar de `__dirname`. Esto es esencial porque al empaquetar el servidor con `pkg` (`dist/aud-server.exe`), `__dirname` apunta al sistema de archivos virtual interno de solo lectura (`snapshot`), mientras que `process.cwd()` apunta a la carpeta física donde se ejecuta el binario y residen `public/`, `configuracion_parametros/` y las carpetas de datos.
- **Constantes de directorios de datos ([`L15-L22`](../server.js#L15-L22)):**
  - `EXCEL_DIR` → `<cwd>/excel-a-convertir`
  - `CSV_UNIDOS_DIR` → `<cwd>/csv-unidos` (`FINAL_CSV_NAME = 'liquidaciones_unificadas.csv'`)
  - `EXCEL_NOVEDADES_DIR` → `<cwd>/excel-a-convertir-novedades`
  - `CSV_UNIDOS_NOVEDADES_DIR` → `<cwd>/csv-unidos-novedades`
  - `CONFIG_DIR` → `<cwd>/configuracion_parametros`
- **Constantes de archivos de configuración ([`L23-L30`](../server.js#L23-L30), [`L3339`](../server.js#L3339)):**
  - `LD_CONFIG_FILE` → `LD_config.csv`
  - `GC_CONFIG_FILE` → `GC_config.csv`
  - `LD_EFECTORES_CONFIG_FILE` → `LD_config_efectores.csv`
  - `LD_CONV_CODIGO_CONFIG_FILE` → `LD_config_Conv_Codigo.csv`
  - `GC_EFECTORES_CONFIG_FILE` → `GC_config_efectores.csv`
  - `GC_CODIGOS_IMPORTES_CONFIG_FILE` → `GC_config_codigos_importes.csv`
  - `GC_SDYF_CONFIG_FILE` → `GC_config_sdyf.csv`
  - `ASIG_A3_CONFIG_FILE` → `Asig_A3_config_agentes_base.csv`
  - `USUARIOS_FILE` → `usuarios.json`
- **Proyección estándar de columnas ([`L53-L87`](../server.js#L53-L87)):** Define la constante global `CAMPOS_LIQUIDACION` con los **33 campos base** (`NIVEL`, `DESCAGENTE`, `NRO_DOCUMENTO`, `HAB_C_AP`, `HAB_S_AP`, `ASIG_FAM`, `TOT_HAB`, `RETENCIONES`, `DESCUENTOS`, `LIQUIDO`, `CARGA_PATRONAL`, `BRUTO_LEY7991`, `PENSION_229_92`, `LIQUIDO_LEY7991`, `COSTO_LABORAL_01`, `COSTO_LABORAL_02`, `SUELDO_MANO`, `SUELDO`, `ANTIGUEDAD`, `DIAS_INASIST`, `D_TRAB`, `ApJubPer`, `PLANTA`, `ORGANISMO`, `FUNCION`, `AGRUPAMIENTO`, `PERIODO_IMPUTADO`, `PERIODO_LIQUIDADO`, `NUMERO_CARGO`, `NRO_REC`, `FECHA_NACIMIENTO`, `ESTADO_LIQUIDACION`, `Area2`) reutilizados por los endpoints de consulta para reducir el peso de las respuestas JSON.

### 5.3 Inicialización Automática en el Arranque ([`L34-L40`](../server.js#L34-L40), [`L3341-L3372`](../server.js#L3341-L3372))

Antes de comenzar a atender peticiones, el servidor ejecuta dos rutinas síncronas de aprovisionamiento (*bootstrap*):

1. **Creación de estructura de carpetas ([`L34-L40`](../server.js#L34-L40)):** Verifica con `fs.existsSync()` y crea mediante `fs.mkdirSync()` las 5 carpetas principales (`EXCEL_DIR`, `CSV_UNIDOS_DIR`, `CONFIG_DIR`, `EXCEL_NOVEDADES_DIR`, `CSV_UNIDOS_NOVEDADES_DIR`). La carpeta temporal `uploads/` es gestionada automáticamente por `multer` al recibir la primera subida.
2. **Inicialización del almacén de usuarios ([`L3341-L3372`](../server.js#L3341-L3372)):** Si `configuracion_parametros/usuarios.json` no existe, escribe sincrónicamente en UTF-8 un arreglo JSON con 3 usuarios semilla:
   - `progra` (rol `programador`, permisos `['all']`).
   - `Admin` (rol `Administrador`, permisos `['conversion-form', 'menu-controles-manuales', 'menu-dashboard-informe', 'menu-liquidacion-completa']`).
   - `Perso` (rol `Personal`, permisos `['conversion-form', 'menu-dashboard-informe']`).

### 5.4 Middlewares y Gestión de Carga de Archivos ([`L42-L48`](../server.js#L42-L48), [`L1937-L2069`](../server.js#L1937-L2069), [`L3422-L3428`](../server.js#L3422-L3428))

El pipeline de Express registra los siguientes middlewares globales (en orden de ejecución) y específicos de ruta:

1. **Archivos estáticos ([`L46`](../server.js#L46)):**
   ```js
   app.use(express.static(path.join(process.cwd(), 'public')));
   ```
   Sirve el frontend SPA directamente desde disco externo al ejecutable, permitiendo modificar la interfaz (`public/index.html`) sin recompilar `aud-server.exe`.
2. **Parser JSON ampliado ([`L47`](../server.js#L47)):**
   ```js
   app.use(express.json({ limit: '50mb' }));
   ```
   Eleva el límite por defecto de Express (100 KB) a `50mb` para admitir el guardado masivo de tablas de configuración (ABM de efectores, códigos e importes, asignaciones A3) y lotes de observaciones.
3. **Parser URL-encoded ampliado ([`L48`](../server.js#L48)):**
   ```js
   app.use(express.urlencoded({ limit: '50mb', extended: true }));
   ```
   Permite cuerpos codificados de formularios complejos de hasta `50mb`.
4. **Carga de archivos con Multer ([`L43`](../server.js#L43), [`L1937-L1972`](../server.js#L1937-L1972), [`L2020-L2045`](../server.js#L2020-L2045)):**
   - Instancia única: `const upload = multer({ dest: 'uploads/' })`.
   - Aplicado a nivel de ruta mediante `upload.array('excelFiles')` en `POST /api/process` y `upload.array('excelFilesNovedades')` en `POST /api/process-novedades`.
   - **Flujo de ingreso:** Cuando `req.body.processMode === 'upload'`, `multer` almacena cada archivo con nombre aleatorio en `uploads/`; luego el endpoint lo traslada síncronamente con `fs.renameSync(tempPath, targetPath)` a `EXCEL_DIR` o `EXCEL_NOVEDADES_DIR` restaurando `file.originalname`. Cuando `processMode === 'default'`, omite `multer` y escanea directamente los archivos `.xlsx`/`.xls` existentes en la carpeta de entrada (en liquidaciones descarta archivos temporales de Office que inician con `~$`, [`L1950`](../server.js#L1950)).
5. **Middleware de autorización `requireProgramador` ([`L3422-L3428`](../server.js#L3422-L3428)):**
   - Inspecciona la cabecera HTTP `req.headers['x-user-role']`.
   - Si equivale exactamente a `'programador'`, delega con `next()`; en caso contrario responde `403 Forbidden`.
   - Protege exclusivamente los 4 endpoints CRUD de gestión de usuarios (`GET/POST /api/users`, `PUT/DELETE /api/users/:username`).

### 5.5 Configuración de Red, Enlace (`bind`) y Modos de Ejecución ([`L14`](../server.js#L14), [`L3522-L3538`](../server.js#L3522-L3538))

Al final del archivo se define el enlace de socket HTTP con dos modos explícitos:

- **Modo activo — Local exclusivo ([`L3528-L3531`](../server.js#L3528-L3531)):**
  ```js
  app.listen(PORT, '127.0.0.1', () => { ... });
  ```
  Escucha únicamente en la interfaz de *loopback* (`127.0.0.1:3000`). Ningún otro equipo de la red local puede conectarse a los endpoints ni a la interfaz web.
- **Modo alternativo (comentado) — Red local ([`L3535-L3538`](../server.js#L3535-L3538)):**
  ```js
  // app.listen(PORT, '0.0.0.0', () => { ... });
  ```
  Disponible para habilitar acceso desde otros dispositivos de la LAN mediante la IP del equipo en el puerto `3000`.
- **Integración con el entorno de escritorio empaquetado:**
  - En desarrollo se inicia mediante `node server.js`.
  - En producción compilada (`npm run build:exe` → `dist/aud-server.exe`), el script [`lanzador.vbs`](../lanzador.vbs) ejecuta `aud-server.exe` en segundo plano con ventana oculta (`0, False`), espera `1500 ms` para completar el enlace en `127.0.0.1:3000` y abre `chrome.exe --app=http://localhost:3000` (con *fallback* al navegador predeterminado).

### 5.6 Autenticación y Gestión de Usuarios del Servidor ([`L3336-L3511`](../server.js#L3336-L3511))

- **Persistencia basada en archivo:** Las cuentas residen en `configuracion_parametros/usuarios.json`, leídas y sobrescritas sincrónicamente con `leerUsuarios()` ([`L3375-L3385`](../server.js#L3375-L3385)) y `guardarUsuarios()` ([`L3388-L3396`](../server.js#L3388-L3396)).
- **Inicio de sesión ([`L3399-L3419`](../server.js#L3399-L3419)):** `POST /api/login` compara `username` (insensible a mayúsculas/minúsculas) y `password` (exacto). Si autentica, devuelve `{ success: true, username, role, permissions }` omitiendo el campo `password` en la respuesta. No mantiene sesiones ni tokens en el servidor; el estado de sesión y la cabecera `x-user-role` son administrados por el frontend.
- **Protección del administrador principal (`progra`):**
  - En edición (`PUT /api/users/:username`, [`L3476-L3478`](../server.js#L3476-L3478)), si el usuario es `progra`, solo permite actualizar `password`, impidiendo alterar su `role` o `permissions`.
  - En eliminación (`DELETE /api/users/:username`, [`L3495-L3497`](../server.js#L3495-L3497)), rechaza con `400 Bad Request` cualquier intento de borrar a `progra`.

### 5.7 Manejo de Streams, Caché Auxiliar y Ciclo de Vida ([`L90-L127`](../server.js#L90-L127), [`L668-L686`](../server.js#L668-L686), [`L3513-L3520`](../server.js#L3513-L3520))

- **Lectura por streams de CSV:** Los endpoints de consulta leen los archivos mediante `fs.createReadStream(path).pipe(csv())`, aplicando filtros y proyecciones fila a fila antes de acumular el resultado en memoria y enviarlo con `res.json(...)`. Esto evita cargar el texto crudo completo de archivos grandes en un único buffer.
- **Generación bajo demanda e invalidación de caché:** Las planillas derivadas (`AuxLDLiquidacion.csv`, `AuxLDLiquidacionCodigos.csv`, `AuxGCLiquidacion.csv`, `AuxResidentesLiquidacion.csv`, `AuxGcNovedades.csv`, `AuxLdNovedades.csv`, `AuxLDNovedadesPorImporte.csv`) se generan solo cuando el endpoint correspondiente detecta que el archivo no existe en disco (`!fs.existsSync(...)`). Cada endpoint `POST /api/config/save-*` invoca a `limpiarPlanillasAuxiliares()` ([`L668-L686`](../server.js#L668-L686)) para eliminar esos 7 archivos y forzar su regeneración con los nuevos parámetros en la siguiente consulta.
- **Seguimiento de lotes procesados:** Tras una ejecución exitosa de `POST /api/process` ([`L1977-L1989`](../server.js#L1977-L1989)) o `POST /api/process-novedades` ([`L2049-L2061`](../server.js#L2049-L2061)), el servidor persiste los nombres de los lotes en `configuracion_parametros/excel-convertidos.csv` y `excel-convertidos-novedades.csv`, utilizados por el frontend para habilitar las vistas de auditoría.
- **Apagado controlado del servidor ([`L3514-L3520`](../server.js#L3514-L3520)):** `POST /api/shutdown` registra el evento en consola, envía la respuesta HTTP `{ success: true, message: 'Apagando el servidor local...' }` y programa `setTimeout(() => process.exit(0), 1000)` para dar margen al cliente a recibir la confirmación antes de cerrar el proceso `aud-server.exe` en segundo plano.

---

## 6. Detalle Breve de Funciones Internas

> Las especificaciones técnicas completas (entradas, salidas, dependencias y lógica paso a paso para armar/reconstruir cada función) residen en [`Doc/funciones.md`](funciones.md) y se mantienen sincronizadas junto con esta tabla mediante [`scripts/doc-manager.js`](../scripts/doc-manager.js) (`npm run doc:sync`).

### 6.1 Funciones de Nivel Superior

<!-- DOC_MANAGER:FUNCS_START file="server.js" -->
| Función | Tipo | Líneas | Ficha técnica | Descripción breve |
| :--- | :--- | :--- | :--- | :--- |
| `limpiarPlanillasAuxiliares()` | `sync` | [`L668-L686`](../server.js#L668-L686) | [Ver ficha](funciones.md#limpiarplanillasauxiliares) | Elimina del disco las 7 planillas auxiliares CSV dependientes de parámetros de configuración para forzar su regeneración automática en la siguiente consulta. |
| `parseDateForSort(dateStr)` | `sync` | [`L921-L926`](../server.js#L921-L926) | [Ver ficha](funciones.md#parsedateforsort) | Convierte una fecha en texto `DD/MM/YYYY` a un objeto `Date` en UTC para poder ordenar cronológicamente vigencias de códigos de Guardias Críticas (enviando fechas vacías o inválidas al final). |
| `formatDateToDDMMYYYY(dateObj)` | `sync` | [`L928-L934`](../server.js#L928-L934) | [Ver ficha](funciones.md#formatdatetoddmmyyyy) | Formatea un objeto `Date` UTC a cadena `DD/MM/YYYY` para persistir fechas de cierre automático (`ACTIVO_HASTA`) en la tabla de códigos e importes de Guardias Críticas. |
| `writeCsvFile(filePath, headers, data)` | `Promise` | [`L1220-L1242`](../server.js#L1220-L1242) | [Ver ficha](funciones.md#writecsvfile) | Escribe de forma asíncrona un arreglo de objetos en un archivo CSV mediante un stream de escritura, aplicando escapado RFC-4180 para celdas con comas o comillas dobles. |
| `ensureAuxLDLiquidacionFiles()` | `async` | [`L1244-L1433`](../server.js#L1244-L1433) | [Ver ficha](funciones.md#ensureauxldliquidacionfiles) | Garantiza la existencia en disco de las dos planillas auxiliares de Libre Disponibilidad del lado Liquidación (`AuxLDLiquidacion.csv` y `AuxLDLiquidacionCodigos.csv`), filtrando los conceptos configurados, despivotando cada código a filas verticales con sus excepciones aritméticas, homologando códigos normatizados y construyendo la llave única `clave` para auditoría. |
| `generateAuxGCLiquidacion()` | `async` | [`L1609-L1688`](../server.js#L1609-L1688) | [Ver ficha](funciones.md#generateauxgcliquidacion) | Genera la planilla auxiliar `AuxGCLiquidacion.csv` a partir de `liquidaciones_unificadas.csv` y las columnas configuradas en `GC_config.csv`, calculando la sumatoria `SUMA_GC`, la clave de agrupación `CLAVE_AGRUPACION` e inicializando el campo `OBSERVACION_EPS` para los controles de Guardias Críticas. |
| `processGCControl(csvFile, filterFn, res)` | `sync` | [`L1690-L1729`](../server.js#L1690-L1729) | [Ver ficha](funciones.md#processgccontrol) | Lee en streaming el archivo auxiliar de Guardias Críticas liquidado, filtra filas según el criterio de período recibido (`filterFn`), agrupa sumando `SUMA_GC` por `CLAVE_AGRUPACION` y envía directamente el arreglo JSON como respuesta HTTP para las vistas *GC Para Control* (mensual) y *GC Para Control Retro* (retroactivo). |
| `normalizeStr(str)` | `sync` | [`L2094-L2097`](../server.js#L2094-L2097) | [Ver ficha](funciones.md#normalizestr) | Estandariza cadenas de texto eliminando tildes/diacríticos, pasando a mayúsculas y quitando espacios extremos para asegurar coincidencias confiables en mapeos de efectores y claves únicas (`CLAVEUNICA`). |
| `generateAuxGcNovedades()` | `async` | [`L2100-L2258`](../server.js#L2100-L2258) | [Ver ficha](funciones.md#generateauxgcnovedades) | Genera y valoriza la planilla auxiliar `AuxGcNovedades.csv` a partir de las novedades de Guardias Críticas (`gc.csv`), normalizando efectores, detectando sábados/domingos/feriados (`SDYF`), armando `clave_importe` y multiplicando las horas trabajadas por el arancel vigente configurado; además elimina `AuxGCLiquidacion.csv` para reiniciar observaciones de un nuevo ciclo. |
| `generateAuxLDNovedadesPorImporte()` | `async` | [`L2260-L2312`](../server.js#L2260-L2312) | [Ver ficha](funciones.md#generateauxldnovedadesporimporte) | Genera la planilla auxiliar `AuxLDNovedadesPorImporte.csv` a partir de las novedades de Libre Disponibilidad (`ld.csv`), filtrando registros aprobados de continuidad o alta con días EPS positivos y agrupando la sumatoria de importes liquidados por DNI. |
| `generateAuxLdNovedades()` | `async` | [`L2316-L2446`](../server.js#L2316-L2446) | [Ver ficha](funciones.md#generateauxldnovedades) | Genera la planilla auxiliar `AuxLdNovedades.csv` a partir de `ld.csv`, estandarizando el código de Libre Disponibilidad a 6 caracteres (`CODIGO_OPTIMO`), homologando `EFECTOR` hacia `ORGANISMO` mediante la tabla de efectores LD, ordenando determinísticamente y construyendo la llave de auditoría `CLAVE_LD`. |
| `readCsvFile(filePath)` | `Promise` | [`L2737-L2749`](../server.js#L2737-L2749) | [Ver ficha](funciones.md#readcsvfile) | Lee un archivo CSV completo en streaming y devuelve todas sus filas como un arreglo de objetos JavaScript envuelto en una `Promise` para simplificar su uso con `async/await`. |
| `parseCsvFloat(val)` | `sync` | [`L2752-L2757`](../server.js#L2752-L2757) | [Ver ficha](funciones.md#parsecsvfloat) | Convierte de forma segura el contenido textual de una celda numérica CSV a número flotante (`number`), limpiando comillas y comas separadoras de miles y devolviendo `0` si el dato no es numérico. |
| `generateAuxResidentesLiquidacion()` | `async` | [`L2760-L2875`](../server.js#L2760-L2875) | [Ver ficha](funciones.md#generateauxresidentesliquidacion) | Genera la planilla auxiliar `AuxResidentesLiquidacion.csv` cruzando los residentes liquidados del período actual con días trabajados contra las novedades activas de `residentes.csv`, calculando los brutos y diferencias proporcionales de los conceptos `003-31` (Criticidad) y `003-91` (Fortalecimiento) y preservando observaciones previas guardadas por documento y cargo. |
| `leerUsuarios()` | `sync` | [`L3375-L3385`](../server.js#L3375-L3385) | [Ver ficha](funciones.md#leerusuarios) | Lee y deserializa la nómina de cuentas de usuario, roles y permisos almacenada en `configuracion_parametros/usuarios.json` para el login y el ABM de usuarios. |
| `guardarUsuarios(usuarios)` | `sync` | [`L3388-L3396`](../server.js#L3388-L3396) | [Ver ficha](funciones.md#guardarusuarios) | Serializa y persiste la nómina completa de usuarios en `configuracion_parametros/usuarios.json` tras altas, ediciones o eliminaciones desde Gestión de Usuarios. |
| `requireProgramador(req, res, next)` | `middleware` | [`L3422-L3428`](../server.js#L3422-L3428) | [Ver ficha](funciones.md#requireprogramador) | Middleware de autorización Express que restringe los endpoints de administración de usuarios (`/api/users*`) exclusivamente a peticiones autenticadas con rol `programador`. |
<!-- DOC_MANAGER:FUNCS_END -->

### 6.2 Utilidades Locales Dentro de Endpoints (2)

| Función | Contenedor | Líneas | Descripción breve |
| :--- | :--- | :--- | :--- |
| `calculateAge(birthDateStr, targetDateObj)` | `GET /api/calculo-ley100` | [`L306-L325`](../server.js#L306-L325) | Calcula la edad exacta en años a una fecha de corte soportando fechas `DD/MM/YYYY` y `YYYY-MM-DD`. |
| `getPreviousMonth(periodoStr)` | `GET /api/asignaciones-familiares` | [`L399-L416`](../server.js#L399-L416) | Obtiene la cadena de período correspondiente al mes inmediatamente anterior en formato `DD/MM/YYYY`. |

---

## 7. Listado Mínimo de Endpoints HTTP (61)

### 7.1 Liquidación General y Controles Base (8)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/liquidacion-completa` | [`L90-L127`](../server.js#L90-L127) | Devuelve todos los registros de `liquidaciones_unificadas.csv` proyectados a `CAMPOS_LIQUIDACION`. |
| `GET` | `/api/unicos-planta` | [`L130-L197`](../server.js#L130-L197) | Devuelve agentes únicos por DNI filtrados por plantas válidas, días trabajados positivos y período actual. |
| `GET` | `/api/ley100` | [`L245-L283`](../server.js#L245-L283) | Devuelve registros liquidados con importe mayor a cero en el concepto `AP100_090_54`. |
| `GET` | `/api/calculo-ley100` | [`L286-L386`](../server.js#L286-L386) | Identifica agentes candidatos a Ley 100% según antigüedad, edad por sexo y fecha de cálculo. |
| `GET` | `/api/asignaciones-familiares` | [`L389-L447`](../server.js#L389-L447) | Filtra liquidaciones con asignaciones familiares (`ASIG_FAM > 0`) contemplando planta regular y reemplazantes. |
| `GET` | `/api/observar-importes` | [`L1084-L1141`](../server.js#L1084-L1141) | Detecta anomalías de importes en sueldo en mano, Ley 7991 y aportes jubilatorios u obra social negativos. |
| `GET` | `/api/observar-planta` | [`L1144-L1196`](../server.js#L1144-L1196) | Detecta inconsistencias entre planta liquidada, agrupamiento, días trabajados y aportes. |
| `GET` | `/api/reemplazos` | [`L1199-L1218`](../server.js#L1199-L1218) | Devuelve registros correspondientes a agentes con planta de reemplazantes. |

### 7.2 Dashboard e Informes (1)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/dashboard-info` | [`L450-L646`](../server.js#L450-L646) | Calcula y devuelve los totales, agregaciones y métricas consolidadas para el Dashboard e Informe Modelo. |

### 7.3 Configuración de Parámetros (17)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/config/available-columns` | [`L651-L665`](../server.js#L651-L665) | Lista las columnas de conceptos (`LIB_0` o `CG_0`) disponibles en el encabezado del CSV unificado. |
| `POST` | `/api/config/save-ld` | [`L689-L701`](../server.js#L689-L701) | Guarda las columnas seleccionadas en `LD_config.csv` e invalida planillas auxiliares. |
| `GET` | `/api/config/load-ld` | [`L704-L713`](../server.js#L704-L713) | Carga las columnas configuradas en `LD_config.csv`. |
| `GET` | `/api/config/load-ld-efectores` | [`L716-L750`](../server.js#L716-L750) | Carga el mapeo de efectores y servicios desde `LD_config_efectores.csv`. |
| `POST` | `/api/config/save-ld-efectores` | [`L753-L771`](../server.js#L753-L771) | Guarda el ABM de efectores LD en `LD_config_efectores.csv` e invalida planillas auxiliares. |
| `GET` | `/api/config/load-ld-conv-codigo` | [`L774-L815`](../server.js#L774-L815) | Carga la tabla de homologación de códigos LD desde `LD_config_Conv_Codigo.csv`. |
| `POST` | `/api/config/save-ld-conv-codigo` | [`L818-L837`](../server.js#L818-L837) | Guarda el ABM de códigos normatizados LD en `LD_config_Conv_Codigo.csv` e invalida planillas auxiliares. |
| `POST` | `/api/config/save-gc` | [`L840-L852`](../server.js#L840-L852) | Guarda las columnas seleccionadas en `GC_config.csv` e invalida planillas auxiliares. |
| `GET` | `/api/config/load-gc` | [`L855-L864`](../server.js#L855-L864) | Carga las columnas configuradas en `GC_config.csv`. |
| `GET` | `/api/config/load-gc-efectores` | [`L867-L885`](../server.js#L867-L885) | Carga la tabla de mapeo de efectores GC desde `GC_config_efectores.csv`. |
| `POST` | `/api/config/save-gc-efectores` | [`L888-L905`](../server.js#L888-L905) | Guarda el ABM de efectores GC en `GC_config_efectores.csv` e invalida planillas auxiliares. |
| `GET` | `/api/config/load-gc-codigos-efectores` | [`L908-L919`](../server.js#L908-L919) | Carga códigos, importes y vigencias de guardias desde `GC_config_codigos_importes.csv`. |
| `POST` | `/api/config/save-gc-codigos-efectores` | [`L937-L1010`](../server.js#L937-L1010) | Guarda códigos e importes GC cerrando vigencias previas automáticamente e invalida planillas auxiliares. |
| `GET` | `/api/config/load-gc-sdyf` | [`L1013-L1024`](../server.js#L1013-L1024) | Carga el calendario de fines de semana y feriados desde `GC_config_sdyf.csv`. |
| `POST` | `/api/config/save-gc-sdyf` | [`L1027-L1044`](../server.js#L1027-L1044) | Guarda el calendario SDYF en `GC_config_sdyf.csv` e invalida planillas auxiliares. |
| `GET` | `/api/config/load-asig-a3` | [`L1047-L1058`](../server.js#L1047-L1058) | Carga la nómina base de agentes A3 desde `Asig_A3_config_agentes_base.csv`. |
| `POST` | `/api/config/save-asig-a3` | [`L1061-L1081`](../server.js#L1061-L1081) | Guarda el ABM de agentes A3 en `Asig_A3_config_agentes_base.csv` e invalida planillas auxiliares. |

### 7.4 Libre Disponibilidad — LD (3)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/ld-liquidacion` | [`L1436-L1455`](../server.js#L1436-L1455) | Devuelve el contenido de `AuxLDLiquidacion.csv` (generándolo bajo demanda si no existe). |
| `GET` | `/api/ld-codigos-separados` | [`L1458-L1482`](../server.js#L1458-L1482) | Devuelve los conceptos LD despivotados con clave homologada desde `AuxLDLiquidacionCodigos.csv`. |
| `GET` | `/api/ld-control-liq-efector` | [`L1485-L1560`](../server.js#L1485-L1560) | Cruza `AuxLDLiquidacionCodigos.csv` (período actual) contra `AuxLdNovedades.csv` por clave y DNI. |

### 7.5 Guardias Críticas — GC (6)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/gc-liquidacion` | [`L1563-L1602`](../server.js#L1563-L1602) | Devuelve liquidaciones con algún concepto configurado en `GC_config.csv` distinto de cero. |
| `GET` | `/api/gc-control` | [`L1731-L1745`](../server.js#L1731-L1745) | Agrupa y suma guardias críticas del período actual (`PERIODO_IMPUTADO === PERIODO_LIQUIDADO`). |
| `GET` | `/api/gc-control-retro` | [`L1747-L1761`](../server.js#L1747-L1761) | Agrupa y suma guardias críticas retroactivas (`PERIODO_IMPUTADO < PERIODO_LIQUIDADO`). |
| `GET` | `/api/gc-liquidacion-eps` | [`L2528-L2622`](../server.js#L2528-L2622) | Cruza liquidaciones GC contra novedades valorizadas por clave para control EPS. |
| `POST` | `/api/gc-liquidacion-eps/save-observaciones` | [`L2625-L2668`](../server.js#L2625-L2668) | Persiste las observaciones editadas por clave de agrupación en `AuxGCLiquidacion.csv`. |
| `GET` | `/api/gc-no-liquidados` | [`L2670-L2734`](../server.js#L2670-L2734) | Lista novedades de guardias críticas que no registran contrapartida liquidada. |

### 7.6 Residentes (4)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/residentes` | [`L200-L242`](../server.js#L200-L242) | Filtra liquidaciones de planta `Residentes` y `Residentes Nacionales` incluyendo `LIB_003_31` y `LIB_003_91`. |
| `GET` | `/api/residentes/control` | [`L2877-L2894`](../server.js#L2877-L2894) | Devuelve el control valorizado de residentes desde `AuxResidentesLiquidacion.csv`. |
| `POST` | `/api/residentes/save-observaciones` | [`L2896-L2952`](../server.js#L2896-L2952) | Persiste observaciones de auditoría de residentes en `AuxResidentesLiquidacion.csv` por DNI y cargo. |
| `GET` | `/api/novedades/residentes-no-liquidados` | [`L2954-L3005`](../server.js#L2954-L3005) | Detecta residentes activos en `residentes.csv` ausentes en la liquidación del período actual. |

### 7.7 Acumulado y Topes Jubilatorios (2)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/preparar-acumulado` | [`L1765-L1897`](../server.js#L1765-L1897) | Procesa agentes con múltiples cargos/liquidaciones y genera el archivo `csv-unidos/AcApJub.csv`. |
| `GET` | `/api/topes-jubilatorios` | [`L1900-L1919`](../server.js#L1900-L1919) | Devuelve el contenido procesado de `AcApJub.csv` para control de topes jubilatorios. |

### 7.8 Procesamiento ETL y Control de Lotes (4)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/lotes-trabajados` | [`L1923-L1935`](../server.js#L1923-L1935) | Devuelve el listado de lotes de liquidación procesados desde `excel-convertidos.csv`. |
| `POST` | `/api/process` | [`L1937-L2002`](../server.js#L1937-L2002) | Recibe o escanea planillas Excel de liquidación, ejecuta `ejecutarProcesoETL` y actualiza el registro de lotes. |
| `GET` | `/api/lotes-novedades-trabajados` | [`L2005-L2017`](../server.js#L2005-L2017) | Devuelve el listado de lotes de novedades procesados desde `excel-convertidos-novedades.csv`. |
| `POST` | `/api/process-novedades` | [`L2020-L2069`](../server.js#L2020-L2069) | Recibe o escanea planillas Excel de novedades, ejecuta `ejecutarProcesoNovedades` y actualiza el registro de lotes. |

### 7.9 Novedades y Reportería Auxiliar (5)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/novedades/resumen` | [`L2072-L2092`](../server.js#L2072-L2092) | Lista los archivos CSV disponibles en `csv-unidos-novedades/` con su cantidad de registros. |
| `GET` | `/api/novedades/aux-ld-novedades`, `/api/novedades/ld-con-clave` | [`L2448-L2465`](../server.js#L2448-L2465) | Devuelve `AuxLdNovedades.csv` con clave homologada `CLAVE_LD` (generándolo bajo demanda). |
| `GET` | `/api/novedades/ld-importes-dni` | [`L2467-L2484`](../server.js#L2467-L2484) | Devuelve `AuxLDNovedadesPorImporte.csv` con importes de novedades LD agrupados por DNI. |
| `GET` | `/api/novedades/gc-para-control` | [`L2486-L2526`](../server.js#L2486-L2526) | Devuelve novedades GC valorizadas y agrupadas por clave desde `AuxGcNovedades.csv`. |
| `GET` | `/api/novedades/:tipo` | [`L3007-L3044`](../server.js#L3007-L3044) | Sirve dinámicamente el CSV de novedades solicitado (`ld`, `reem`, `gc`, `residentes`, `criticidad`, `fortalecimiento`, etc.). |

### 7.10 Borrado de Lotes y Archivos (5)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `DELETE` | `/api/borrar-liquidacion` | [`L3047-L3081`](../server.js#L3047-L3081) | Elimina los archivos de liquidación convertidos, unificados, seguimiento de lotes y opcionalmente los Excel de entrada. |
| `DELETE` | `/api/borrar-a3` | [`L3083-L3166`](../server.js#L3083-L3166) | Elimina selectivamente los archivos Excel, CSV y registros de seguimiento pertenecientes al lote A3. |
| `DELETE` | `/api/borrar-novedad` | [`L3168-L3197`](../server.js#L3168-L3197) | Elimina todos los archivos de novedades (Excel y CSV) y su registro de lotes trabajados. |
| `DELETE` | `/api/borrar-novedades-guardias` | [`L3199-L3262`](../server.js#L3199-L3262) | Elimina selectivamente archivos Excel/CSV y auxiliares vinculados a novedades de Guardias Críticas (`gc*`). |
| `DELETE` | `/api/borrar-novedades-residentes` | [`L3264-L3334`](../server.js#L3264-L3334) | Elimina selectivamente archivos Excel/CSV y auxiliares vinculados a novedades de Residentes (`residentes*`). |

### 7.11 Autenticación, Usuarios y Control del Servidor (6)

| Método | Ruta | Líneas | Descripción |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/login` | [`L3399-L3419`](../server.js#L3399-L3419) | Valida credenciales contra `usuarios.json` y devuelve usuario, rol y permisos sin contraseña. |
| `GET` | `/api/users` | [`L3431-L3434`](../server.js#L3431-L3434) | Devuelve la nómina completa de usuarios registrados (requiere rol `programador`). |
| `POST` | `/api/users` | [`L3437-L3461`](../server.js#L3437-L3461) | Crea un nuevo usuario validando duplicados y lo persiste en `usuarios.json` (requiere rol `programador`). |
| `PUT` | `/api/users/:username` | [`L3464-L3489`](../server.js#L3464-L3489) | Actualiza contraseña, rol o permisos de un usuario protegiendo privilegios de `progra` (requiere rol `programador`). |
| `DELETE` | `/api/users/:username` | [`L3492-L3511`](../server.js#L3492-L3511) | Elimina un usuario existente impidiendo borrar a `progra` (requiere rol `programador`). |
| `POST` | `/api/shutdown` | [`L3514-L3520`](../server.js#L3514-L3520) | Responde confirmación JSON y finaliza el proceso del servidor local tras 1 segundo (`process.exit(0)`). |
