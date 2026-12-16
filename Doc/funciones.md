# Catálogo Técnico de Funciones (`Doc/funciones.md`)

> **Administrado por [`scripts/doc-manager.js`](../scripts/doc-manager.js)**  
> Este archivo concentra la especificación técnica completa de cada función del proyecto con el detalle necesario para **armarla o reconstruirla** directamente desde su ficha.  
> Los bloques `<!-- INDEX:START -->` y `<!-- META:START -->` se sincronizan automáticamente mediante `npm run doc:sync`; las secciones técnicas redactadas se preservan intactas.

## Índice General

<!-- INDEX:START -->
| Función | Archivo | Líneas | Tipo | Exportada | Estado |
| :--- | :--- | :--- | :--- | :--- | :--- |
| [`limpiarPlanillasAuxiliares`](#limpiarplanillasauxiliares) | [`server.js`](../server.js) | [`L668-L686`](../server.js#L668-L686) | `sync` | No | `Documentada` |
| [`parseDateForSort`](#parsedateforsort) | [`server.js`](../server.js) | [`L921-L926`](../server.js#L921-L926) | `sync` | No | `Documentada` |
| [`formatDateToDDMMYYYY`](#formatdatetoddmmyyyy) | [`server.js`](../server.js) | [`L928-L934`](../server.js#L928-L934) | `sync` | No | `Documentada` |
| [`writeCsvFile`](#writecsvfile) | [`server.js`](../server.js) | [`L1220-L1242`](../server.js#L1220-L1242) | `Promise` | No | `Documentada` |
| [`ensureAuxLDLiquidacionFiles`](#ensureauxldliquidacionfiles) | [`server.js`](../server.js) | [`L1244-L1433`](../server.js#L1244-L1433) | `async` | No | `Documentada` |
| [`generateAuxGCLiquidacion`](#generateauxgcliquidacion) | [`server.js`](../server.js) | [`L1609-L1688`](../server.js#L1609-L1688) | `async` | No | `Documentada` |
| [`processGCControl`](#processgccontrol) | [`server.js`](../server.js) | [`L1690-L1729`](../server.js#L1690-L1729) | `sync` | No | `Documentada` |
| [`normalizeStr`](#normalizestr) | [`server.js`](../server.js) | [`L2094-L2097`](../server.js#L2094-L2097) | `sync` | No | `Documentada` |
| [`generateAuxGcNovedades`](#generateauxgcnovedades) | [`server.js`](../server.js) | [`L2100-L2258`](../server.js#L2100-L2258) | `async` | No | `Documentada` |
| [`generateAuxLDNovedadesPorImporte`](#generateauxldnovedadesporimporte) | [`server.js`](../server.js) | [`L2260-L2312`](../server.js#L2260-L2312) | `async` | No | `Documentada` |
| [`generateAuxLdNovedades`](#generateauxldnovedades) | [`server.js`](../server.js) | [`L2316-L2446`](../server.js#L2316-L2446) | `async` | No | `Documentada` |
| [`readCsvFile`](#readcsvfile) | [`server.js`](../server.js) | [`L2737-L2749`](../server.js#L2737-L2749) | `Promise` | No | `Documentada` |
| [`parseCsvFloat`](#parsecsvfloat) | [`server.js`](../server.js) | [`L2752-L2757`](../server.js#L2752-L2757) | `sync` | No | `Documentada` |
| [`generateAuxResidentesLiquidacion`](#generateauxresidentesliquidacion) | [`server.js`](../server.js) | [`L2760-L2875`](../server.js#L2760-L2875) | `async` | No | `Documentada` |
| [`leerUsuarios`](#leerusuarios) | [`server.js`](../server.js) | [`L3375-L3385`](../server.js#L3375-L3385) | `sync` | No | `Documentada` |
| [`guardarUsuarios`](#guardarusuarios) | [`server.js`](../server.js) | [`L3388-L3396`](../server.js#L3388-L3396) | `sync` | No | `Documentada` |
| [`requireProgramador`](#requireprogramador) | [`server.js`](../server.js) | [`L3422-L3428`](../server.js#L3422-L3428) | `middleware` | No | `Documentada` |
<!-- INDEX:END -->

---

## Funciones de `server.js` — Ver arquitectura en [`Doc/server.md`](server.md)

<!-- FUNC:START id="server.js::limpiarPlanillasAuxiliares" -->
### `limpiarPlanillasAuxiliares`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::limpiarPlanillasAuxiliares` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L668-L686`](../server.js#L668-L686) |
| **Tipo** | `sync` |
| **Firma** | `function limpiarPlanillasAuxiliares()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Elimina del disco las 7 planillas auxiliares CSV dependientes de parámetros de configuración para forzar su regeneración automática en la siguiente consulta.  
**Referencia funcional:** [`MANUAL_USUARIO.md §3.9 — Regeneración Automática de Reportes Auxiliares`](../MANUAL_USUARIO.md#L414-L416).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:** Verifica existencia física en disco de los 7 archivos auxiliares definidos en las carpetas `CSV_UNIDOS_DIR` y `CSV_UNIDOS_NOVEDADES_DIR`.

#### Salidas
- **Valor de retorno:** `void` (`undefined`).
- **Efectos secundarios:**
  - Elimina sincrónicamente con `fs.unlinkSync()` los archivos existentes entre:
    1. `csv-unidos-novedades/AuxGcNovedades.csv`
    2. `csv-unidos/AuxGCLiquidacion.csv`
    3. `csv-unidos/AuxResidentesLiquidacion.csv`
    4. `csv-unidos-novedades/AuxLDNovedadesPorImporte.csv`
    5. `csv-unidos-novedades/AuxLdNovedades.csv`
    6. `csv-unidos/AuxLDLiquidacionCodigos.csv`
    7. `csv-unidos/AuxLDLiquidacion.csv`
  - Emite mensaje de confirmación o advertencia por consola con prefijo `[SERVER]`.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_DIR`, `CSV_UNIDOS_NOVEDADES_DIR`.
- **Archivos (E/S):** Escritura/borrado sobre las 7 planillas CSV auxiliares en `csv-unidos/` y `csv-unidos-novedades/`.
- **Funciones / Módulos invocados:** `path.join()`, `fs.existsSync()`, `fs.unlinkSync()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Abrir un bloque `try { ... } catch (e) { ... }` para evitar interrumpir el flujo del endpoint de guardado si falla el borrado de algún archivo.
2. Declarar el arreglo `archivos` con las 7 rutas absolutas construidas mediante `path.join(...)` combinando `CSV_UNIDOS_NOVEDADES_DIR` y `CSV_UNIDOS_DIR`.
3. Recorrer `archivos` con `.forEach(p => ...)`: si `fs.existsSync(p)` es verdadero, ejecutar `fs.unlinkSync(p)`.
4. Registrar en consola `[SERVER] 🧹 Planillas auxiliares borradas tras actualización de configuración.`.
5. En `catch (e)`, registrar el error en `console.error` con `[SERVER] ⚠️ Error al borrar planillas auxiliares:` y `e.message` sin relanzar la excepción.

#### Manejo de Errores y Casos Borde
- Si alguno de los 7 archivos no existe en disco, se omite silenciosamente gracias a `fs.existsSync(p)`.
- Si un archivo está bloqueado por otro proceso (ej. abierto en Excel en Windows), el error es capturado en el `catch` y logueado sin tumbar la respuesta HTTP del endpoint de configuración.

#### Ejemplo de Uso
```js
// Invocado al final de cada endpoint POST /api/config/save-*
fs.writeFileSync(LD_CONFIG_FILE, content, 'utf8');
limpiarPlanillasAuxiliares();
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::parseDateForSort" -->
### `parseDateForSort`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::parseDateForSort` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L921-L926`](../server.js#L921-L926) |
| **Tipo** | `sync` |
| **Firma** | `function parseDateForSort(dateStr)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Convierte una fecha en texto `DD/MM/YYYY` a un objeto `Date` en UTC para poder ordenar cronológicamente vigencias de códigos de Guardias Críticas (enviando fechas vacías o inválidas al final).  
**Referencia funcional:** [`MANUAL_USUARIO.md §3.5 — Configuración de Códigos Guardias Críticas Importes`](../MANUAL_USUARIO.md#L365-L380).

#### Entradas
- **Parámetros:**
  - `dateStr`: `string` (opcional) — fecha esperada en formato `DD/MM/YYYY` (ej. `ACTIVO_DESDE`).
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** `Date` en UTC (`YYYY-MM-DDT00:00:00Z`), o la fecha máxima representable en JS (`new Date(8640000000000000)`) cuando `dateStr` es vacía o no tiene 3 segmentos.
- **Efectos secundarios:** Ninguno (función pura).

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Ninguno.
- **Funciones / Módulos invocados:** Constructor nativo `Date`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Si `!dateStr`, retornar `new Date(8640000000000000)`.
2. Dividir `dateStr` por `'/'` en `parts`.
3. Si `parts.length === 3`, construir y retornar `new Date(\`${parts[2]}-${parts[1]}-${parts[0]}T00:00:00Z\`)`.
4. En cualquier otro formato, retornar `new Date(8640000000000000)`.

#### Manejo de Errores y Casos Borde
- Fechas nulas, vacías o sin 3 componentes separados por `/` no lanzan error y se ubican al final en ordenamientos ascendentes.
- Usa sufijo `T00:00:00Z` para evitar desplazamientos por zona horaria local.

#### Ejemplo de Uso
```js
group.sort((a, b) => parseDateForSort(a.ACTIVO_DESDE) - parseDateForSort(b.ACTIVO_DESDE));
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::formatDateToDDMMYYYY" -->
### `formatDateToDDMMYYYY`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::formatDateToDDMMYYYY` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L928-L934`](../server.js#L928-L934) |
| **Tipo** | `sync` |
| **Firma** | `function formatDateToDDMMYYYY(dateObj)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Formatea un objeto `Date` UTC a cadena `DD/MM/YYYY` para persistir fechas de cierre automático (`ACTIVO_HASTA`) en la tabla de códigos e importes de Guardias Críticas.  
**Referencia funcional:** [`MANUAL_USUARIO.md §3.5 — Cierre Automático de Vigencias`](../MANUAL_USUARIO.md#L375-L378).

#### Entradas
- **Parámetros:**
  - `dateObj`: `Date` (obligatorio) — fecha válida calculada en UTC.
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** `string` en formato `DD/MM/YYYY` (con ceros a la izquierda en día y mes), o `''` si `dateObj` es nulo o inválido (`isNaN(dateObj)`).
- **Efectos secundarios:** Ninguno (función pura).

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Ninguno.
- **Funciones / Módulos invocados:** `Date.prototype.getUTCDate()`, `getUTCMonth()`, `getUTCFullYear()`, `String.prototype.padStart()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Validar `if (!dateObj || isNaN(dateObj)) return ''`.
2. Obtener el día UTC (`d`) y el mes UTC `+ 1` (`m`) formateados a 2 dígitos con `.padStart(2, '0')`.
3. Obtener el año UTC completo (`y = dateObj.getUTCFullYear()`).
4. Retornar `${d}/${m}/${y}`.

#### Manejo de Errores y Casos Borde
- Ante `null`, `undefined` o `Invalid Date`, devuelve cadena vacía `''` sin lanzar excepción.
- Opera siempre con métodos `getUTC*` para mantener simetría con `parseDateForSort()`.

#### Ejemplo de Uso
```js
const hastaDate = new Date(nextDate.getTime() - 24 * 60 * 60 * 1000);
current.ACTIVO_HASTA = formatDateToDDMMYYYY(hastaDate); // "30/06/2026"
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::writeCsvFile" -->
### `writeCsvFile`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::writeCsvFile` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L1220-L1242`](../server.js#L1220-L1242) |
| **Tipo** | `Promise` |
| **Firma** | `function writeCsvFile(filePath, headers, data)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Escribe de forma asíncrona un arreglo de objetos en un archivo CSV mediante un stream de escritura, aplicando escapado RFC-4180 para celdas con comas o comillas dobles.

#### Entradas
- **Parámetros:**
  - `filePath`: `string` (obligatorio) — ruta absoluta o relativa del archivo CSV de salida.
  - `headers`: `string[]` (obligatorio) — lista ordenada de nombres de columnas a escribir en la cabecera y usar como claves de cada objeto.
  - `data`: `Array<Record<string, any>>` (obligatorio) — arreglo de filas (objetos) a serializar.
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** `Promise<void>` que resuelve cuando el stream emite `'finish'` y rechaza ante cualquier error de escritura o excepción síncrona.
- **Efectos secundarios:** Crea o sobrescribe el archivo CSV en `filePath` con separador coma (`,`) y salto de línea `\n`.

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Escritura en `filePath`.
- **Funciones / Módulos invocados:** `fs.createWriteStream()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Retornar `new Promise((resolve, reject) => { ... })` envolviendo toda la ejecución en un bloque `try { ... } catch (e) { reject(e); }`.
2. Abrir un stream de escritura con `const stream = fs.createWriteStream(filePath)`.
3. Escribir la fila de cabecera encerrando cada nombre de columna entre comillas dobles (`headers.map(h => \`"${h}"\`).join(',') + '\n'`).
4. Iterar cada objeto `row` en `data`:
5. Para cada columna `h` de `headers`, convertir `row[h]` a `String` (o cadena vacía `''` si es `undefined` o `null`).
6. Si el valor contiene `"` o `,`, duplicar las comillas internas (`val.replace(/"/g, '""')`) y envolver el resultado entre comillas dobles (`"${val}"`).
7. Unir las celdas de la fila con `,` y escribir la línea terminada en `\n` con `stream.write(line + '\n')`.
8. Cerrar el stream con `stream.end()` y enlazar los eventos `stream.on('finish', resolve)` y `stream.on('error', reject)`.

#### Manejo de Errores y Casos Borde
- Valores `undefined` o `null` en cualquier propiedad de `row` se serializan como cadena vacía `''`.
- Celdas con comas o comillas dobles se escapan duplicando comillas (`""`) y rodeando la celda con `"..."`.
- Errores al abrir/escribir el archivo se propagan rechazando la `Promise` tanto desde `try/catch` como desde `stream.on('error')`.

#### Ejemplo de Uso
```js
await writeCsvFile(
    path.join(CSV_UNIDOS_DIR, 'AuxLDLiquidacion.csv'),
    ['NRO_DOCUMENTO', 'DESCAGENTE', 'ORGANISMO'],
    [{ NRO_DOCUMENTO: '30123456', DESCAGENTE: 'PEREZ, JUAN', ORGANISMO: 'SIPROSA' }]
);
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::ensureAuxLDLiquidacionFiles" -->
### `ensureAuxLDLiquidacionFiles`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::ensureAuxLDLiquidacionFiles` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L1244-L1433`](../server.js#L1244-L1433) |
| **Tipo** | `async` |
| **Firma** | `async function ensureAuxLDLiquidacionFiles()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Garantiza la existencia en disco de las dos planillas auxiliares de Libre Disponibilidad del lado Liquidación (`AuxLDLiquidacion.csv` y `AuxLDLiquidacionCodigos.csv`), filtrando los conceptos configurados, despivotando cada código a filas verticales con sus excepciones aritméticas, homologando códigos normatizados y construyendo la llave única `clave` para auditoría.  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.3 — LD Liquidación y LD Codigos Separados`](../MANUAL_USUARIO.md#L118-L167) y [`§3.8 — Configuración de LD Códigos Normatizados`](../MANUAL_USUARIO.md#L403-L413).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:**
  - `csv-unidos/liquidaciones_unificadas.csv` (`FINAL_CSV_NAME`).
  - `configuracion_parametros/LD_config.csv` (`LD_CONFIG_FILE`, columnas activas de LD).
  - `configuracion_parametros/LD_config_Conv_Codigo.csv` (`LD_CONV_CODIGO_CONFIG_FILE`, equivalencia `Codigo Optimo` → `codigo_para_clave`).

#### Salidas
- **Valor de retorno:** `Promise<boolean>` — retorna `true` si los auxiliares ya existían o se generaron correctamente; `false` si falta el CSV unificado o si `LD_config.csv` no tiene columnas configuradas.
- **Efectos secundarios:**
  - Crea `csv-unidos/AuxLDLiquidacion.csv` (33 campos base de `CAMPOS_LIQUIDACION` + columnas de `LD_config.csv`).
  - Crea `csv-unidos/AuxLDLiquidacionCodigos.csv` con las 6 columnas de control al inicio (`clave`, `Codigo_Optimo`, `Importe_Optimo`, `numero_Copia`, `numero_ld_agente`, `Codigo_para_clave`) seguidas de las columnas de `AuxLDLiquidacion.csv`.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_DIR`, `FINAL_CSV_NAME`, `LD_CONFIG_FILE`, `LD_CONV_CODIGO_CONFIG_FILE`, `CAMPOS_LIQUIDACION`.
- **Archivos (E/S):** Lee `liquidaciones_unificadas.csv`, `LD_config.csv` y `LD_config_Conv_Codigo.csv`; escribe `AuxLDLiquidacion.csv` y `AuxLDLiquidacionCodigos.csv`.
- **Funciones / Módulos invocados:** `writeCsvFile()`, `fs.existsSync()`, `fs.readFileSync()`, `fs.createReadStream()`, `fs.writeFileSync()`, `csv-parser`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Si ya existen ambos archivos (`AuxLDLiquidacion.csv` y `AuxLDLiquidacionCodigos.csv`), retornar `true` de inmediato. Si no existe `liquidaciones_unificadas.csv`, retornar `false`.
2. Leer `LD_CONFIG_FILE` línea por línea descartando el encabezado `"columna"` para cargar `configColumns`. Si está vacío, retornar `false`.
3. Leer en streaming `liquidaciones_unificadas.csv` conservando solo filas donde al menos una columna de `configColumns` tenga valor numérico distinto de `0`. Proyectar `CAMPOS_LIQUIDACION` + `configColumns` (default `'0'`).
4. Ordenar `results` por `NRO_DOCUMENTO` ascendente numérico (`parseInt`) y luego `PERIODO_IMPUTADO` descendente (`localeCompare`), y persistir en `AuxLDLiquidacion.csv` vía `writeCsvFile()` (o archivo vacío si no hay filas).
5. Despivotar cada fila de `results` recorriendo sus columnas (con contador local `numero_Copia = 1`): evaluar columnas que contengan `003_`, `031`, `032`, `033` o cuyos últimos 6 caracteres sin espacios estén en `['003G46', '031G46', '003G47', '031G47']`.
6. Aplicar excepciones aritméticas: omitir `LIB_032_34` y `LIB_033_34` como filas propias; sumar `LIB_032_34` dentro de `LIB_003_34` y `LIB_033_34` dentro de `LIB_031_34`.
7. Emitir registro en `codigosTemp` si es código `G` con `val !== 0`, o concepto general con `val > 0`. Calcular `Codigo_Optimo` (últimos 6 caracteres sin espacios; los códigos `G` se dejan tal cual y el resto reemplaza `_` por `-`) e `Importe_Optimo = Number(val.toFixed(2))`.
8. Ordenar `codigosTemp` por `NRO_DOCUMENTO` ascendente numérico y luego `Codigo_Optimo` ascendente (`localeCompare`).
9. Cargar `LD_CONV_CODIGO_CONFIG_FILE` en `convCodigoMap` (detectando separador `;` o `,`, limpiando BOM y tolerando variantes de encabezado) indexando clave exacta y en mayúsculas.
10. Recorrer `codigosTemp` asignando contador secuencial por documento `numero_ld_agente` (reinicia en `1` al cambiar `NRO_DOCUMENTO`), buscando `Codigo_para_clave` en `convCodigoMap` (`''` si no existe) y armando `clave = "${docStr}${Codigo_para_clave}${orgStr}${numero_ld_agente}"`.
11. Persistir `AuxLDLiquidacionCodigos.csv` con `writeCsvFile()` anteponiendo las 6 columnas de control y retornar `true`.

#### Manejo de Errores y Casos Borde
- Si no existen columnas en `LD_config.csv` o falta `liquidaciones_unificadas.csv`, retorna `false` sin lanzar error.
- Si un `Codigo_Optimo` no figura en `LD_config_Conv_Codigo.csv`, `Codigo_para_clave` queda en cadena vacía `''` sin abortar el proceso.
- Maneja BOM UTF-8 (`\uFEFF`) y separador `;` o `,` en `LD_config_Conv_Codigo.csv`.

#### Ejemplo de Uso
```js
const ok = await ensureAuxLDLiquidacionFiles();
if (!ok) return res.json([]);
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::generateAuxGCLiquidacion" -->
### `generateAuxGCLiquidacion`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::generateAuxGCLiquidacion` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L1609-L1688`](../server.js#L1609-L1688) |
| **Tipo** | `async` |
| **Firma** | `async function generateAuxGCLiquidacion()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Genera la planilla auxiliar `AuxGCLiquidacion.csv` a partir de `liquidaciones_unificadas.csv` y las columnas configuradas en `GC_config.csv`, calculando la sumatoria `SUMA_GC`, la clave de agrupación `CLAVE_AGRUPACION` e inicializando el campo `OBSERVACION_EPS` para los controles de Guardias Críticas.  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.3 — GC Liquidación, GC Para Control y Control GC Liquidacion a Eps`](../MANUAL_USUARIO.md#L107-L110) y [`§3.2 — Mapeo de Columnas (LD y GC)`](../MANUAL_USUARIO.md#L341-L347).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:**
  - `csv-unidos/liquidaciones_unificadas.csv` (`FINAL_CSV_NAME`).
  - `configuracion_parametros/GC_config.csv` (`GC_CONFIG_FILE`, columnas activas de Guardias Críticas).

#### Salidas
- **Valor de retorno:** `Promise<boolean>` — resuelve `true` si escribió al menos 1 registro en `AuxGCLiquidacion.csv`; `false` si `GC_config.csv` no tiene columnas o no se encontraron filas coincidentes.
- **Efectos secundarios:** Crea o sobrescribe `csv-unidos/AuxGCLiquidacion.csv` en UTF-8 con las columnas `CLAVE_AGRUPACION`, `OBSERVACION_EPS`, `SUMA_GC`, los 33 campos de `CAMPOS_LIQUIDACION` y las columnas de `GC_config.csv`.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_DIR`, `FINAL_CSV_NAME`, `GC_CONFIG_FILE`, `CAMPOS_LIQUIDACION`.
- **Archivos (E/S):** Lee `liquidaciones_unificadas.csv` y `GC_config.csv`; escribe `AuxGCLiquidacion.csv`.
- **Funciones / Módulos invocados:** `path.join()`, `fs.existsSync()`, `fs.readFileSync()`, `fs.createReadStream()`, `fs.writeFileSync()`, `csv-parser`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Verificar que exista `liquidaciones_unificadas.csv`; si no existe, lanzar `Error('Archivo unificado no encontrado')`.
2. Leer `GC_CONFIG_FILE` línea por línea descartando el encabezado inicial para poblar `configColumns`. Si `configColumns.length === 0`, retornar `false`.
3. Leer en streaming `liquidaciones_unificadas.csv` filtrando filas donde al menos una columna de `configColumns` tenga un número válido distinto de `0`.
4. Para cada fila válida construir `newRow` con:
   - `CLAVE_AGRUPACION = (row.NRO_DOCUMENTO || '').toString().trimEnd() + (row.ORGANISMO || '').toString().trimEnd()`.
   - `OBSERVACION_EPS = ''` (vacío inicial limpio).
   - `SUMA_GC`: suma de `parseFloat(row[col]) || 0` para todas las columnas de `configColumns`, formateada con `.toFixed(2)`.
   - Copia de los 33 campos de `CAMPOS_LIQUIDACION` (`?? ''`) y de cada columna de `configColumns` (`?? '0'`).
5. Al finalizar el stream, si `results.length === 0`, resolver `false`.
6. Serializar `results` a CSV escapando comas y comillas dobles (`""`), escribir `AuxGCLiquidacion.csv` con `fs.writeFileSync()` en UTF-8 y resolver `true`.

#### Manejo de Errores y Casos Borde
- Al regenerarse `AuxGCLiquidacion.csv`, `OBSERVACION_EPS` se reinicia en `''` intencionalmente para no arrastrar anotaciones de ciclos anteriores.
- Si el archivo unificado falta, la función lanza excepción para que el endpoint devuelva error HTTP `500`.

#### Ejemplo de Uso
```js
if (!fs.existsSync(auxLiqPath)) {
    await generateAuxGCLiquidacion();
}
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::processGCControl" -->
### `processGCControl`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::processGCControl` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L1690-L1729`](../server.js#L1690-L1729) |
| **Tipo** | `sync` |
| **Firma** | `function processGCControl(csvFile, filterFn, res)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Lee en streaming el archivo auxiliar de Guardias Críticas liquidado, filtra filas según el criterio de período recibido (`filterFn`), agrupa sumando `SUMA_GC` por `CLAVE_AGRUPACION` y envía directamente el arreglo JSON como respuesta HTTP para las vistas *GC Para Control* (mensual) y *GC Para Control Retro* (retroactivo).  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.3 — GC Para Control y GC Para Control Retro`](../MANUAL_USUARIO.md#L184-L190).

#### Entradas
- **Parámetros:**
  - `csvFile`: `string` (obligatorio) — nombre del archivo CSV dentro de `CSV_UNIDOS_DIR` (típicamente `'AuxGCLiquidacion.csv'`).
  - `filterFn`: `(row: Record<string, string>) => boolean` (obligatorio) — predicado que decide si la fila entra en el reporte (ej. `pImp === pLiq` o `pImp < pLiq`).
  - `res`: `Express.Response` (obligatorio) — objeto de respuesta HTTP donde se escribe el JSON final o el error.
- **Datos externos leídos:** `csv-unidos/<csvFile>`.

#### Salidas
- **Valor de retorno:** `void` (responde asincrónicamente sobre `res`).
- **Efectos secundarios:** Envía HTTP `200` con un arreglo de objetos agrupados (`ORGANISMO`, `NRO_DOCUMENTO`, `NIVEL`, `NUMERO_LIQ`, `DESCAGENTE`, `PERIODO_IMPUTADO`, `NUMERO_CARGO`, `PERIODO_LIQUIDADO`, `SUMA` con 2 decimales, `GC: ''`, `CLAVE`), o `404`/`500` en caso de error.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_DIR`.
- **Archivos (E/S):** Lectura en streaming de `csv-unidos/<csvFile>`.
- **Funciones / Módulos invocados:** `path.join()`, `fs.existsSync()`, `fs.createReadStream()`, `csv-parser`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Construir `auxPath = path.join(CSV_UNIDOS_DIR, csvFile)`. Si no existe, retornar `res.status(404).json({ error: 'Archivo auxiliar no encontrado' })`.
2. Inicializar `groupings = new Map()` y abrir `fs.createReadStream(auxPath).pipe(csv())`.
3. Por cada fila, evaluar `if (filterFn(row))`:
4. Usar `clave = row.CLAVE_AGRUPACION`: si no está en `groupings`, insertar el objeto base con los metadatos del agente y `SUMA = parseFloat(row.SUMA_GC) || 0`; si ya existe, acumular `existing.SUMA += parseFloat(row.SUMA_GC) || 0`.
5. En `'end'`, transformar `groupings.values()` formateando `SUMA: r.SUMA.toFixed(2)` y responder con `res.json(results)`.
6. En `'error'`, responder `res.status(500).json({ error: err.message })`.

#### Manejo de Errores y Casos Borde
- Si el archivo auxiliar no existe en disco, responde `404` sin romper el servidor.
- Valores vacíos o no numéricos en `SUMA_GC` se tratan como `0`.

#### Ejemplo de Uso
```js
processGCControl('AuxGCLiquidacion.csv', (row) => {
    return (row.PERIODO_IMPUTADO || '').trim() === (row.PERIODO_LIQUIDADO || '').trim();
}, res);
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::normalizeStr" -->
### `normalizeStr`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::normalizeStr` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2094-L2097`](../server.js#L2094-L2097) |
| **Tipo** | `sync` |
| **Firma** | `function normalizeStr(str)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Estandariza cadenas de texto eliminando tildes/diacríticos, pasando a mayúsculas y quitando espacios extremos para asegurar coincidencias confiables en mapeos de efectores y claves únicas (`CLAVEUNICA`).  
**Referencia funcional:** [`MANUAL_USUARIO.md §3.5`](../MANUAL_USUARIO.md#L380) y [`§3.7 — Configuración de LD Efectores`](../MANUAL_USUARIO.md#L394-L397).

#### Entradas
- **Parámetros:**
  - `str`: `string` (opcional) — texto de entrada (efector, servicio, tipo de guardia o clave).
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** `string` normalizado en mayúsculas sin acentos ni espacios laterales, o `''` si `str` es falsy.
- **Efectos secundarios:** Ninguno (función pura).

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Ninguno.
- **Funciones / Módulos invocados:** `String.prototype.normalize('NFD')`, `.replace()`, `.toUpperCase()`, `.trim()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Si `!str`, retornar `''`.
2. Descomponer caracteres acentuados con `str.normalize('NFD')`.
3. Eliminar marcas diacríticas Unicode con `.replace(/[\u0300-\u036f]/g, '')`.
4. Aplicar `.toUpperCase().trim()` y retornar el resultado.

#### Manejo de Errores y Casos Borde
- Entradas `null`, `undefined` o `''` retornan `''`.
- Garantiza que términos como `"Cirugía"` y `"CIRUGIA"` coincidan exactamente al cruzar CSVs.

#### Ejemplo de Uso
```js
normalizeStr('  Dirección de Enfermería  '); // "DIRECCION DE ENFERMERIA"
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::generateAuxGcNovedades" -->
### `generateAuxGcNovedades`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::generateAuxGcNovedades` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2100-L2258`](../server.js#L2100-L2258) |
| **Tipo** | `async` |
| **Firma** | `async function generateAuxGcNovedades()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Genera y valoriza la planilla auxiliar `AuxGcNovedades.csv` a partir de las novedades de Guardias Críticas (`gc.csv`), normalizando efectores, detectando sábados/domingos/feriados (`SDYF`), armando `clave_importe` y multiplicando las horas trabajadas por el arancel vigente configurado; además elimina `AuxGCLiquidacion.csv` para reiniciar observaciones de un nuevo ciclo.  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.7 — Novedades GC Para Control`](../MANUAL_USUARIO.md#L256-L260) y [`§3.5 — Configuración de Códigos Guardias Críticas Importes`](../MANUAL_USUARIO.md#L365-L380).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:**
  - `csv-unidos-novedades/gc.csv` (columnas `Efector`, `Documento`, `Fecha`, `Tipo Guardia`, `Tipo Nivel`, `Horas` y originales).
  - `configuracion_parametros/GC_config_efectores.csv` (`GC_EFECTORES_CONFIG_FILE`, separador `,`).
  - `configuracion_parametros/GC_config_sdyf.csv` (`GC_SDYF_CONFIG_FILE`, separador `;`, `DIA;SDYF`).
  - `configuracion_parametros/GC_config_codigos_importes.csv` (`GC_CODIGOS_IMPORTES_CONFIG_FILE`, separador `;`, `CLAVEUNICA;...;IMPORTE`).

#### Salidas
- **Valor de retorno:** `Promise<boolean>` — resuelve `true` al generar el archivo, o `false` si `gc.csv` no contiene filas.
- **Efectos secundarios:**
  - Elimina `csv-unidos/AuxGCLiquidacion.csv` si existía (forzando su regeneración limpia).
  - Crea o sobrescribe `csv-unidos-novedades/AuxGcNovedades.csv` agregando `EfectorTransformado`, `clave`, `SDYF`, `clave_importe` e `importe_guardia`.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_NOVEDADES_DIR`, `CSV_UNIDOS_DIR`, `GC_EFECTORES_CONFIG_FILE`, `GC_SDYF_CONFIG_FILE`, `GC_CODIGOS_IMPORTES_CONFIG_FILE`.
- **Archivos (E/S):** Lee `gc.csv` y 3 archivos `GC_config_*.csv`; borra `AuxGCLiquidacion.csv`; escribe `AuxGcNovedades.csv`.
- **Funciones / Módulos invocados:** `normalizeStr()`, `path.join()`, `fs.existsSync()`, `fs.unlinkSync()`, `fs.createReadStream()`, `fs.writeFileSync()`, `csv-parser`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Si existe `csv-unidos/AuxGCLiquidacion.csv`, eliminarlo con `fs.unlinkSync()` para limpiar observaciones previas.
2. Verificar existencia de `csv-unidos-novedades/gc.csv`; si no existe, lanzar `Error('Archivo origen de Novedades GC no encontrado')`.
3. Cargar `efectoresMap` desde `GC_EFECTORES_CONFIG_FILE` (`EFECTORES` en mayúsculas → `NUEVOS EFECTORES`, manejando BOM `\uFEFF`).
4. Cargar `sdyfMap` desde `GC_SDYF_CONFIG_FILE` (separador `;`, `DIA` en `DD/MM/YYYY` → `SDYF` en mayúsculas).
5. Cargar `importesMap` desde `GC_CODIGOS_IMPORTES_CONFIG_FILE` (separador `;`): parsear `IMPORTE` eliminando espacios y puntos de miles y cambiando `,` a `.`, indexando por `normalizeStr(CLAVEUNICA)` **respetando siempre el primer registro encontrado** (`if (!importesMap.has(normalizedKey))`).
6. Leer en streaming `gc.csv`. Por cada fila:
   - Mapear `EfectorTransformado = efectoresMap.get(efectorRaw) || ''` y armar `clave = doc + transformado`.
   - Normalizar `Fecha` (soportando `YYYY-MM-DD`, `YYYY/MM/DD` y `DD/MM/YYYY` sin hora) a `DD/MM/YYYY` y consultar `sdyfMap` para definir `sdyfVal = 'SI'` o `''`.
   - Construir `prefijo = (sdyfVal === 'SI') ? 'S,DYF' : 'LAV'` y `claveImporte = prefijo + tipoGuardia + tipoNivel.charAt(0)`.
   - Buscar `importeBase = importesMap.get(normalizeStr(claveImporte)) || 0`; calcular `importeGuardiaFinal = importeBase > 0 ? importeBase * horas : 1` (valor centinela `1` si no encontró tarifa).
7. Al finalizar el stream, si `results.length === 0`, resolver `false`; de lo contrario serializar a CSV escapando `,`, `"` y `\n`, escribir `AuxGcNovedades.csv` en UTF-8 y resolver `true`.

#### Manejo de Errores y Casos Borde
- El año de las fechas en `GC_config_sdyf.csv` debe coincidir con el de `gc.csv`; de lo contrario todas las fechas caen en `'LAV'`.
- Si una `CLAVEUNICA` no se encuentra o tiene importe `0`, asigna `importe_guardia = 1` como marcador de alerta visible en auditoría.
- Ante claves repetidas en `GC_config_codigos_importes.csv`, prevalece la primera fila (la más reciente por el orden descendente de guardado).

#### Ejemplo de Uso
```js
if (!fs.existsSync(auxNovedadesPath)) {
    await generateAuxGcNovedades();
}
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::generateAuxLDNovedadesPorImporte" -->
### `generateAuxLDNovedadesPorImporte`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::generateAuxLDNovedadesPorImporte` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2260-L2312`](../server.js#L2260-L2312) |
| **Tipo** | `async` |
| **Firma** | `async function generateAuxLDNovedadesPorImporte()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Genera la planilla auxiliar `AuxLDNovedadesPorImporte.csv` a partir de las novedades de Libre Disponibilidad (`ld.csv`), filtrando registros aprobados de continuidad o alta con días EPS positivos y agrupando la sumatoria de importes liquidados por DNI.  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.7 — Novedades LD Importes Por DNI`](../MANUAL_USUARIO.md#L269-L275).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:** `csv-unidos-novedades/ld.csv` (columnas `ESTADO`, `MODALIDAD`, `DIAS EPS`, `DNI`, `APELLIDO Y NOMBRE`, `IMPORTE LIQUIDADO`).

#### Salidas
- **Valor de retorno:** `Promise<void>`.
- **Efectos secundarios:** Crea o sobrescribe `csv-unidos-novedades/AuxLDNovedadesPorImporte.csv` con encabezados `DNI,APELLIDO Y NOMBRE,SUMA_IMPORTE` y registra la cantidad de registros generados en consola.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_NOVEDADES_DIR`.
- **Archivos (E/S):** Lee `csv-unidos-novedades/ld.csv`; escribe `csv-unidos-novedades/AuxLDNovedadesPorImporte.csv`.
- **Funciones / Módulos invocados:** `path.join()`, `fs.existsSync()`, `fs.createReadStream()`, `fs.writeFileSync()`, `csv-parser`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Verificar existencia de `csv-unidos-novedades/ld.csv`; si no existe, lanzar `Error('Archivo origen de Novedades LD no encontrado')`.
2. Inicializar `groupedData = new Map()` y leer `ld.csv` en streaming (UTF-8, separador `,`, encabezados recortados con `.trim()`).
3. Para cada fila, normalizar `estado = (row['ESTADO'] || '').trim().toLowerCase()`, `modalidad = (row['MODALIDAD'] || '').trim().toUpperCase()` y convertir `DIAS EPS` reemplazando `,` por `.` a `parseFloat`.
4. Filtrar estrictamente registros que cumplan `estado === 'aprobado' && (modalidad === 'CONTINUIDAD' || modalidad === 'ALTA') && !isNaN(diasEps) && diasEps > 0`.
5. Parsear `IMPORTE LIQUIDADO` (reemplazando `,` por `.`, default `0`) y acumular su suma en `groupedData` indexado por `DNI` (conservando el primer `APELLIDO Y NOMBRE` visto).
6. Convertir `groupedData.values()` en filas con `SUMA_IMPORTE` formateado a 2 decimales (`.toFixed(2)`).
7. Serializar el CSV (encerrando entre comillas las celdas que contengan coma `,`) y escribirlo en UTF-8 con `fs.writeFileSync()`.

#### Manejo de Errores y Casos Borde
- Lanza error si falta `ld.csv`, permitiendo que el endpoint `/api/novedades/ld-importes-dni` responda `500`.
- Ignora filas sin `DNI` y convierte comas decimales (`,`) a punto (`.`) antes de `parseFloat`.

#### Ejemplo de Uso
```js
if (!fs.existsSync(auxPath)) {
    await generateAuxLDNovedadesPorImporte();
}
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::generateAuxLdNovedades" -->
### `generateAuxLdNovedades`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::generateAuxLdNovedades` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2316-L2446`](../server.js#L2316-L2446) |
| **Tipo** | `async` |
| **Firma** | `async function generateAuxLdNovedades()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Genera la planilla auxiliar `AuxLdNovedades.csv` a partir de `ld.csv`, estandarizando el código de Libre Disponibilidad a 6 caracteres (`CODIGO_OPTIMO`), homologando `EFECTOR` hacia `ORGANISMO` mediante la tabla de efectores LD, ordenando determinísticamente y construyendo la llave de auditoría `CLAVE_LD`.  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.7 — Novedades LD con Clave`](../MANUAL_USUARIO.md#L277-L290) y [`§3.7 — Configuración de LD Efectores`](../MANUAL_USUARIO.md#L394-L401).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:**
  - `csv-unidos-novedades/ld.csv` (columnas `DNI`, `TIPO LD`/`TIPO_LD`, `IMPORTE LD`/`IMPORTE_LD`, `EFECTOR` y columnas originales).
  - `configuracion_parametros/LD_config_efectores.csv` (con *fallback* a `LD_config_efector.csv`).

#### Salidas
- **Valor de retorno:** `Promise<boolean>` (`true` al completar la generación).
- **Efectos secundarios:** Crea o sobrescribe `csv-unidos-novedades/AuxLdNovedades.csv` con `CLAVE_LD`, `CODIGO_OPTIMO`, `IMPORTE_OPTIMO`, `NUMERO_LD_AGENTE` al inicio, todas las columnas originales en el medio y `ORGANISMO` al final.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_NOVEDADES_DIR`, `LD_EFECTORES_CONFIG_FILE`, `CONFIG_DIR`.
- **Archivos (E/S):** Lee `ld.csv` y `LD_config_efectores.csv`; escribe `AuxLdNovedades.csv`.
- **Funciones / Módulos invocados:** `normalizeStr()`, `path.join()`, `fs.existsSync()`, `fs.readFileSync()`, `fs.createReadStream()`, `fs.writeFileSync()`, `csv-parser`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Validar que exista `csv-unidos-novedades/ld.csv`; si falta, lanzar `Error('Archivo origen de Novedades LD (ld.csv) no encontrado')`.
2. Cargar `LD_EFECTORES_CONFIG_FILE` (o `LD_config_efector.csv`) detectando separador (`;` o `,`) y limpiando BOM. Poblar `efectoresMap` indexando cada `EFECTOR` en 3 variantes: literal, `.toUpperCase()` y `normalizeStr(efector)` → `NUEVO EFECTOR`.
3. Leer `ld.csv` en streaming capturando sus encabezados originales (`origHeaders`). Por cada fila:
4. Derivar `CODIGO_OPTIMO` desde `TIPO LD` (o `TIPO_LD`) rellenando con ceros a la izquierda hasta 6 caracteres (`length === 5` → `'0' + tipoLd`, `length === 4` → `'00' + tipoLd`, o `padStart(6, '0')` si `< 6`), y copiar `IMPORTE_OPTIMO` desde `IMPORTE LD` (o `IMPORTE_LD`).
5. Ordenar todas las filas por `DNI` ascendente numérico (`parseInt`) y desempate por `CODIGO_OPTIMO` ascendente (`localeCompare`).
6. Recorrer la lista ordenada llevando el contador `agenteCounter` por documento (`NUMERO_LD_AGENTE`, reinicia en `1` al cambiar `DNI`).
7. Resolver `ORGANISMO` buscando `EFECTOR` en `efectoresMap` por coincidencia exacta → mayúsculas → `normalizeStr()`, dejando `''` si no hay mapeo.
8. Armar `CLAVE_LD = "${dniStr}${CODIGO_OPTIMO}${ORGANISMO}${NUMERO_LD_AGENTE}"`.
9. Reordenar encabezados como `['CLAVE_LD', 'CODIGO_OPTIMO', 'IMPORTE_OPTIMO', 'NUMERO_LD_AGENTE', ...origFiltered, 'ORGANISMO']`, serializar escapando comas/comillas/saltos de línea y escribir `AuxLdNovedades.csv` en UTF-8. Retornar `true`.

#### Manejo de Errores y Casos Borde
- Tolera nombres alternativos de columna (`TIPO LD`/`TIPO_LD`, `IMPORTE LD`/`IMPORTE_LD`, `EFECTOR`/`EFECTORES`, `NUEVO EFECTOR`/`ORGANISMO`) y BOM UTF-8.
- Si `LD_config_efectores.csv` no existe o un efector no tiene equivalencia, `ORGANISMO` queda vacío `''` sin detener la generación.

#### Ejemplo de Uso
```js
if (!fs.existsSync(auxPath)) {
    await generateAuxLdNovedades();
}
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::readCsvFile" -->
### `readCsvFile`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::readCsvFile` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2737-L2749`](../server.js#L2737-L2749) |
| **Tipo** | `Promise` |
| **Firma** | `function readCsvFile(filePath)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Lee un archivo CSV completo en streaming y devuelve todas sus filas como un arreglo de objetos JavaScript envuelto en una `Promise` para simplificar su uso con `async/await`.

#### Entradas
- **Parámetros:**
  - `filePath`: `string` (obligatorio) — ruta absoluta o relativa del archivo CSV a leer.
- **Datos externos leídos:** Contenido del archivo CSV indicado por `filePath`.

#### Salidas
- **Valor de retorno:** `Promise<Array<Record<string, string>>>` con todas las filas parseadas (o `[]` si el archivo no existe).
- **Efectos secundarios:** Ninguno (solo lectura en disco).

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Lectura en `filePath`.
- **Funciones / Módulos invocados:** `fs.existsSync()`, `fs.createReadStream()`, `csv-parser` (`csv()`).

#### Lógica Paso a Paso (Especificación de Armado)
1. Retornar `new Promise((resolve, reject) => { ... })`.
2. Si `!fs.existsSync(filePath)`, resolver inmediatamente con `[]`.
3. Inicializar `const results = []`.
4. Abrir `fs.createReadStream(filePath).pipe(csv())`, acumular cada fila en `results` en el evento `'data'`, resolver con `results` en `'end'` y rechazar con `err` en `'error'`.

#### Manejo de Errores y Casos Borde
- Si el archivo no existe, no rechaza la promesa: devuelve `[]` de forma segura para los controles de Residentes y Novedades.
- Cualquier error de lectura/parseo del stream rechaza la promesa vía `reject(err)`.

#### Ejemplo de Uso
```js
const rows = await readCsvFile(path.join(CSV_UNIDOS_DIR, 'AuxResidentesLiquidacion.csv'));
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::parseCsvFloat" -->
### `parseCsvFloat`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::parseCsvFloat` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2752-L2757`](../server.js#L2752-L2757) |
| **Tipo** | `sync` |
| **Firma** | `function parseCsvFloat(val)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Convierte de forma segura el contenido textual de una celda numérica CSV a número flotante (`number`), limpiando comillas y comas separadoras de miles y devolviendo `0` si el dato no es numérico.

#### Entradas
- **Parámetros:**
  - `val`: `string | number | null | undefined` — valor bruto de una celda CSV (ej. `"1,250.50"`, `30`, `""`).
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** `number` flotante válido, o `0` si el valor está vacío o resulta `NaN`.
- **Efectos secundarios:** Ninguno (función pura).

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Ninguno.
- **Funciones / Módulos invocados:** `parseFloat()`, `isNaN()`, `String.prototype.replace()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Si `!val`, retornar `0`.
2. Convertir a texto y limpiar comillas dobles, comas y espacios laterales: `val.toString().replace(/"/g, '').replace(/,/g, '').trim()`.
3. Parsear con `parseFloat(cleaned)`.
4. Retornar `isNaN(parsed) ? 0 : parsed`.

#### Manejo de Errores y Casos Borde
- Asume punto (`.`) como separador decimal y coma (`,`) como separador de miles (la elimina).
- Valores vacíos, `null`, `undefined` o alfabéticos devuelven `0` evitando propagar `NaN` en cálculos de diferencias de Residentes.

#### Ejemplo de Uso
```js
const dTrab = parseCsvFloat(row.D_TRAB); // 30
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::generateAuxResidentesLiquidacion" -->
### `generateAuxResidentesLiquidacion`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::generateAuxResidentesLiquidacion` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L2760-L2875`](../server.js#L2760-L2875) |
| **Tipo** | `async` |
| **Firma** | `async function generateAuxResidentesLiquidacion()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Genera la planilla auxiliar `AuxResidentesLiquidacion.csv` cruzando los residentes liquidados del período actual con días trabajados contra las novedades activas de `residentes.csv`, calculando los brutos y diferencias proporcionales de los conceptos `003-31` (Criticidad) y `003-91` (Fortalecimiento) y preservando observaciones previas guardadas por documento y cargo.  
**Referencia funcional:** [`MANUAL_USUARIO.md §2.3 — Control Residentes de Liquidacion a Novedades`](../MANUAL_USUARIO.md#L200-L215) y [`§5.3 — Cruce de Ambos Orígenes`](../MANUAL_USUARIO.md#L490-L498).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:**
  - `csv-unidos/liquidaciones_unificadas.csv` (`FINAL_CSV_NAME`).
  - `csv-unidos-novedades/residentes.csv` (filtrado a `estado === 'Activo'`, columnas `DNI`, `NIVEL`, `ImporteEscalaCriticidad003_31`, `ImporteEscalaForta003_91`).
  - `csv-unidos/AuxResidentesLiquidacion.csv` (si ya existe, para preservar `OBSERVACION` por `NRO_DOCUMENTO + '_' + NUMERO_CARGO`).

#### Salidas
- **Valor de retorno:** `Promise<boolean>` (`true` al completar la escritura).
- **Efectos secundarios:** Crea o sobrescribe `csv-unidos/AuxResidentesLiquidacion.csv` en UTF-8 con 19 columnas encabezadas por `OBSERVACION`, `BRUTO 003-31`, `DIFERENCIAS 003-31`, `BRUTO 003-91`, `DIFERENCIAS 003-91` y 14 campos de liquidación.

#### Dependencias
- **Constantes / Globales:** `CSV_UNIDOS_DIR`, `FINAL_CSV_NAME`, `CSV_UNIDOS_NOVEDADES_DIR`.
- **Archivos (E/S):** Lee `liquidaciones_unificadas.csv`, `residentes.csv` y (opcional) `AuxResidentesLiquidacion.csv`; escribe `AuxResidentesLiquidacion.csv`.
- **Funciones / Módulos invocados:** `readCsvFile()`, `parseCsvFloat()`, `path.join()`, `fs.existsSync()`, `fs.writeFileSync()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Verificar que exista `liquidaciones_unificadas.csv`; si no existe, lanzar `Error('Archivo liquidaciones_unificadas.csv no encontrado.')`.
2. Cargar `novedadesMap` leyendo `residentes.csv` con `readCsvFile()`: indexar únicamente filas con `dni && estado === 'Activo'` bajo la llave `dni + nivelNovedad.toUpperCase()`.
3. Si ya existe `AuxResidentesLiquidacion.csv`, cargar `existingObservations` mapeando `NRO_DOCUMENTO + '_' + NUMERO_CARGO` → `OBSERVACION`.
4. Leer `liquidaciones_unificadas.csv` con `readCsvFile()` y filtrar filas que cumplan simultáneamente:
   - `PLANTA === 'Residentes' || PLANTA === 'Residentes Nacionales'`
   - `PERIODO_IMPUTADO === PERIODO_LIQUIDADO`
   - `parseCsvFloat(D_TRAB) !== 0`
5. Para cada fila válida, construir la llave de cruce `lookupKey = doc + NIVEL.charAt(6).toUpperCase() + NIVEL.charAt(7)` y buscar la novedad en `novedadesMap`.
6. Calcular los importes proporcionales por días efectivos (`dTrab - diasInasist` sobre base mensual de 30 días):
   - `dif31 = lib31 - ((bruto31 / 30) * (dTrab - diasInasist))`
   - `dif91 = lib91 - ((bruto91 / 30) * (dTrab - diasInasist))`
7. Asignar `OBSERVACION`:
   - Si no hubo coincidencia en `novedadesMap`: conservar observación previa si existe y es distinta de `'Obs-'`; en caso contrario asignar `'01-No Encontrado en Novedades de Residentes'`.
   - Si hubo coincidencia: conservar observación previa si existe, o inicializar en `'Obs-'`.
8. Proyectar las 5 columnas calculadas (formateadas con `.toFixed(2)`) seguidas de `['NIVEL', 'DESCAGENTE', 'NRO_DOCUMENTO', 'DIAS_INASIST', 'D_TRAB', 'PLANTA', 'ORGANISMO', 'FUNCION', 'PERIODO_IMPUTADO', 'PERIODO_LIQUIDADO', 'NUMERO_CARGO', 'Area2', 'LIB_003_31', 'LIB_003_91']`.
9. Serializar a CSV escapando comas, comillas y saltos de línea, escribir `AuxResidentesLiquidacion.csv` en UTF-8 y retornar `true`.

#### Manejo de Errores y Casos Borde
- Si `residentes.csv` no existe, `novedadesMap` queda vacío y todos los residentes liquidados se marcan con `'01-No Encontrado en Novedades de Residentes'` y brutos en `0.00`.
- Si `NIVEL` tiene menos de 8 caracteres, `charAt(6)`/`charAt(7)` retornan `''` sin lanzar excepción.
- Todas las conversiones numéricas usan `parseCsvFloat()` para evitar propagación de `NaN`.

#### Ejemplo de Uso
```js
if (!fs.existsSync(auxPath)) {
    await generateAuxResidentesLiquidacion();
}
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::leerUsuarios" -->
### `leerUsuarios`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::leerUsuarios` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L3375-L3385`](../server.js#L3375-L3385) |
| **Tipo** | `sync` |
| **Firma** | `function leerUsuarios()` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Lee y deserializa la nómina de cuentas de usuario, roles y permisos almacenada en `configuracion_parametros/usuarios.json` para el login y el ABM de usuarios.  
**Referencia funcional:** [`MANUAL_USUARIO.md §4.2 y §4.3 — Roles y Gestión de Usuarios`](../MANUAL_USUARIO.md#L429-L451).

#### Entradas
- **Parámetros:**
  - Ninguno.
- **Datos externos leídos:** Archivo JSON `configuracion_parametros/usuarios.json` (`USUARIOS_FILE`).

#### Salidas
- **Valor de retorno:** `Array<{ username: string, password: string, role: string, permissions: string[] }>` con los usuarios registrados, o `[]` si el archivo no existe o falla el parseo.
- **Efectos secundarios:** Registra error en `console.error` si ocurre una falla de lectura o JSON inválido.

#### Dependencias
- **Constantes / Globales:** `USUARIOS_FILE`.
- **Archivos (E/S):** Lectura síncrona UTF-8 de `configuracion_parametros/usuarios.json`.
- **Funciones / Módulos invocados:** `fs.existsSync()`, `fs.readFileSync()`, `JSON.parse()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Abrir un bloque `try { ... } catch (e) { ... }`.
2. Si `fs.existsSync(USUARIOS_FILE)`, leer el archivo con `fs.readFileSync(USUARIOS_FILE, 'utf8')` y retornar `JSON.parse(data)`.
3. En `catch (e)`, loguear `"Error al leer usuarios.json:"` con `console.error`.
4. Si el archivo no existe o hubo error, retornar `[]`.

#### Manejo de Errores y Casos Borde
- Nunca lanza excepciones no controladas hacia los endpoints; devuelve arreglo vacío como respaldo seguro ante corrupción o ausencia del archivo.

#### Ejemplo de Uso
```js
const usuarios = leerUsuarios();
const usuario = usuarios.find(u => u.username.toLowerCase() === username.toLowerCase());
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::guardarUsuarios" -->
### `guardarUsuarios`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::guardarUsuarios` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L3388-L3396`](../server.js#L3388-L3396) |
| **Tipo** | `sync` |
| **Firma** | `function guardarUsuarios(usuarios)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Serializa y persiste la nómina completa de usuarios en `configuracion_parametros/usuarios.json` tras altas, ediciones o eliminaciones desde Gestión de Usuarios.  
**Referencia funcional:** [`MANUAL_USUARIO.md §4.3 — Persistencia de Datos de Usuarios`](../MANUAL_USUARIO.md#L443-L451).

#### Entradas
- **Parámetros:**
  - `usuarios`: `Array<{ username: string, password: string, role: string, permissions: string[] }>` (obligatorio) — lista completa actualizada de usuarios.
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** `boolean` (`true` si escribió correctamente en disco, `false` si ocurrió un error).
- **Efectos secundarios:** Sobrescribe `configuracion_parametros/usuarios.json` en UTF-8 con indentación de 2 espacios y loguea en `console.error` ante falla.

#### Dependencias
- **Constantes / Globales:** `USUARIOS_FILE`.
- **Archivos (E/S):** Escritura síncrona UTF-8 en `configuracion_parametros/usuarios.json`.
- **Funciones / Módulos invocados:** `JSON.stringify(usuarios, null, 2)`, `fs.writeFileSync()`.

#### Lógica Paso a Paso (Especificación de Armado)
1. Abrir un bloque `try { ... } catch (e) { ... }`.
2. Escribir `JSON.stringify(usuarios, null, 2)` en `USUARIOS_FILE` con codificación `'utf8'` mediante `fs.writeFileSync()`.
3. Retornar `true`.
4. En `catch (e)`, registrar `"Error al guardar usuarios.json:"` con `console.error` y retornar `false`.

#### Manejo de Errores y Casos Borde
- Permite a los endpoints (`POST/PUT/DELETE /api/users`) distinguir fallo de escritura y responder `500 Internal Server Error` sin caer el proceso del servidor.

#### Ejemplo de Uso
```js
if (guardarUsuarios(usuarios)) {
    res.json({ success: true, user: nuevoUsuario });
}
```
<!-- FUNC:END -->

---

<!-- FUNC:START id="server.js::requireProgramador" -->
### `requireProgramador`

<!-- META:START -->
| Campo | Valor |
| :--- | :--- |
| **ID** | `server.js::requireProgramador` |
| **Archivo** | [`server.js`](../server.js) |
| **Ubicación** | [`L3422-L3428`](../server.js#L3422-L3428) |
| **Tipo** | `middleware` |
| **Firma** | `function requireProgramador(req, res, next)` |
| **Exportada** | No |
| **Estado** | `Documentada` |
<!-- META:END -->

#### Objetivo
Middleware de autorización Express que restringe los endpoints de administración de usuarios (`/api/users*`) exclusivamente a peticiones autenticadas con rol `programador`.  
**Referencia funcional:** [`MANUAL_USUARIO.md §4.2 y §4.3 — Gestión de Usuarios (Exclusivo de Programador)`](../MANUAL_USUARIO.md#L431-L444).

#### Entradas
- **Parámetros:**
  - `req`: `Express.Request` — petición HTTP entrante; se inspecciona `req.headers['x-user-role']`.
  - `res`: `Express.Response` — objeto de respuesta HTTP usado para devolver `403` si no está autorizado.
  - `next`: `Express.NextFunction` — callback para continuar hacia el controlador de ruta.
- **Datos externos leídos:** Ninguno.

#### Salidas
- **Valor de retorno:** Llama a `next()` si el rol es `'programador'`, o responde HTTP `403 Forbidden` con `{ error: 'Acceso denegado. Se requieren permisos de programador.' }`.
- **Efectos secundarios:** Corta la cadena de middlewares y cierra la respuesta HTTP en caso de acceso denegado.

#### Dependencias
- **Constantes / Globales:** Ninguna.
- **Archivos (E/S):** Ninguno.
- **Funciones / Módulos invocados:** API de middlewares de Express (`req.headers`, `res.status().json()`, `next()`).

#### Lógica Paso a Paso (Especificación de Armado)
1. Leer `const userRole = req.headers['x-user-role']`.
2. Comparar estrictamente `if (userRole === 'programador')` y retornar `next()`.
3. Si no coincide o falta la cabecera, responder `res.status(403).json({ error: 'Acceso denegado. Se requieren permisos de programador.' })`.

#### Manejo de Errores y Casos Borde
- La comparación es sensible a mayúsculas/minúsculas (`'programador'`).
- Si la cabecera `x-user-role` no llega en la petición (`undefined`), se rechaza automáticamente con `403`.

#### Ejemplo de Uso
```js
app.get('/api/users', requireProgramador, (req, res) => {
    res.json(leerUsuarios());
});
```
<!-- FUNC:END -->

---
