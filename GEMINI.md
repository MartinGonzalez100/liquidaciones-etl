---
description: Mapa técnico y funcional resumido del sistema liquidaciones-etl para conectar módulos, archivos, claves de cruce, endpoints y reglas de negocio.
---

# Contexto del Sistema: `liquidaciones-etl` (`c:\proyecto-aud`)

Aplicación web local de **ETL y Auditoría de Liquidaciones vs. Novedades Mensuales** (SIPROSA Tucumán).
- **Stack:** Node.js + Express 5 (`server.js`, puerto `3000`, `127.0.0.1`) + Frontend SPA monolítico (`public/index.html` con DataTables, Chart.js, FontAwesome) + CSVs en disco (sin DB activa; `CARGA_ACTIVADA = false` en `etl_runner.js`).
- **Empaquetado:** `pkg` + Inno Setup (`build-portable.js`, `setup.iss`, `lanzador.vbs`).
- **Reglas obligatorias del asistente:** Leer y cumplir siempre [`.antigravity_rules.md`](.antigravity_rules.md) (español siempre; **NO** hacer commit/push ni editar `MANUAL_USUARIO.md` salvo pedido literal; **NO** modificar lógica probada sin pedir permiso).

---

## 1. Arquitectura y Flujos ETL

```text
excel-a-convertir/*.xlsx           ──► etl_runner.js (conversor → limpiador → unificador)
                                       └─► csv-convertido/*_limpio.csv ──► csv-unidos/liquidaciones_unificadas.csv
                                       └─► Control lotes: configuracion_parametros/excel-convertidos.csv

excel-a-convertir-novedades/*.xlsx ──► etl_novedades_runner.js (prefijos: ld, reem, gc, residentes, criticidad, fortalecimiento)
                                       └─► csv-unidos-novedades/<prefijo>.csv
                                       └─► Control lotes: configuracion_parametros/excel-convertidos-novedades.csv
```

- **Pre-check Liquidaciones:** `quitarFiltrosExcel()` y `comprobarSinFiltrosExcel()` en `services/conversor.js` antes de convertir.
- **Proyección estándar:** `CAMPOS_LIQUIDACION` (33 columnas base en `server.js`: `NRO_DOCUMENTO`, `DESCAGENTE`, `NIVEL`, `PLANTA`, `ORGANISMO`, `PERIODO_IMPUTADO`, `PERIODO_LIQUIDADO`, `NUMERO_CARGO`, `D_TRAB`, `DIAS_INASIST`, `TOT_HAB`, `LIQUIDO`, `SUELDO_MANO`, `ApJubPer`, `Area2`, etc.).
- **Bloqueo de vistas:** El frontend exige `bothLotesExist` (lotes de liquidación y novedades cargados) para habilitar módulos de auditoría y configuración (salvo Inicio y Gestión de Usuarios para `programador`).

---

## 2. Archivos de Configuración (`configuracion_parametros/`)

Al guardar **cualquier** configuración, el servidor ejecuta `limpiarPlanillasAuxiliares()` para borrar auxiliares cacheados y forzar su recálculo con los nuevos parámetros.

| Archivo | Sep / Encoding | Columnas Clave | Endpoints (`server.js`) | Impacta en |
| :--- | :--- | :--- | :--- | :--- |
| `LD_config.csv` | `\n` / UTF-8 | `columna` | `GET /api/config/load-ld`, `POST /save-ld` | `AuxLDLiquidacion`, `AuxLDLiquidacionCodigos`, Dashboard |
| `LD_config_efectores.csv` | `;` / UTF-8 BOM | `EFECTOR;SERVICIO;NUEVO EFECTOR` | `GET /load-ld-efectores`, `POST /save-ld-efectores` | Mapea `EFECTOR` → `ORGANISMO` en `AuxLdNovedades` |
| `LD_config_Conv_Codigo.csv` | `;` / UTF-8 BOM | `Codigo Optimo;codigo_para_clave` | `GET /load-ld-conv-codigo`, `POST /save-ld-conv-codigo` | Normaliza `Codigo_Optimo` → `Codigo_para_clave` en `AuxLDLiquidacionCodigos` |
| `GC_config.csv` | `\n` / UTF-8 | `columna` | `GET /load-gc`, `POST /save-gc` | `AuxGCLiquidacion` (`SUMA_GC`), GC Liquidación, Dashboard |
| `GC_config_efectores.csv` | `,` / UTF-8 | `EFECTORES,NUEVOS EFECTORES` | `GET /load-gc-efectores`, `POST /save-gc-efectores` | Mapea `Efector` en `AuxGcNovedades` |
| `GC_config_codigos_importes.csv` | `;` / UTF-8 BOM | `CLAVEUNICA;...;IMPORTE;ACTIVO_DESDE;ACTIVO_HASTA` | `GET /load-gc-codigos-efectores`, `POST /save-gc-codigos-efectores` | Valorización de guardias en `AuxGcNovedades` (cierre auto de vigencias) |
| `GC_config_sdyf.csv` | `;` / UTF-8 | `DIA;SDYF` | `GET /load-gc-sdyf`, `POST /save-gc-sdyf` | Feriados/fines de semana en `AuxGcNovedades` |
| `Asig_A3_config_agentes_base.csv` | `;` / `latin1` | `DESCAGENTE;NRO_DOCUMENTO;ASIG_FAM;PLANTA;ORGANISMO` | `GET /load-asig-a3`, `POST /save-asig-a3` | Base de control Asignaciones A3 |
| `usuarios.json` | JSON / UTF-8 | `username`, `password`, `role`, `permissions[]` | `/api/login`, CRUD `/api/users` | Control de acceso y visibilidad de menús/acordeones |

---

## 3. Mapa de Conexiones por Módulo y Claves de Cruce

### A. Libre Disponibilidad (LD) — *Foco activo*
Conecta **Liquidaciones** (`csv-unidos/`) con **Novedades** (`csv-unidos-novedades/`) mediante claves homologadas:

1. **Lado Liquidación (`ensureAuxLDLiquidacionFiles()`):**
   - `AuxLDLiquidacion.csv`: Filtra `liquidaciones_unificadas.csv` con algún concepto de `LD_config.csv != 0`. Orden: `NRO_DOCUMENTO` ASC, `PERIODO_IMPUTADO` DESC.
   - `AuxLDLiquidacionCodigos.csv`: Despivota columnas LD (`003_`, `031`, `032`, `033` con importe `> 0`, y códigos especiales `003G46`, `031G46`, `003G47`, `031G47` con importe `!== 0`).
     - **Excepciones aritméticas:** `LIB_032_34` y `LIB_033_34` no generan fila propia; se absorben en `LIB_003_34` y `LIB_031_34` respectivamente.
     - **`Codigo_Optimo`:** Últimos 6 caracteres sin espacios con `_` → `-` (ej. `LIB_031_38` → `031-38`; los `G` conservan `G`).
     - **Orden previo a numerar:** `NRO_DOCUMENTO` ASC numérico, luego `Codigo_Optimo` ASC → asigna contador secuencial por documento `numero_ld_agente` (`1, 2, ...`).
     - **`Codigo_para_clave`:** Buscado en `LD_config_Conv_Codigo.csv` por `Codigo_Optimo` (ej. `031-38` → `003-38`).
     - **Llave:** `clave = NRO_DOCUMENTO + Codigo_para_clave + ORGANISMO + numero_ld_agente`.
     - **Primeras columnas:** `clave`, `Codigo_Optimo`, `Importe_Optimo`, `numero_Copia`, `numero_ld_agente`, `Codigo_para_clave`, + campos de `AuxLDLiquidacion`.

2. **Lado Novedades (`generateAuxLdNovedades()` y `generateAuxLDNovedadesPorImporte()`):**
   - `AuxLdNovedades.csv` (desde `ld.csv`):
     - **`CODIGO_OPTIMO`:** `TIPO LD` con padding a 6 caracteres (`padStart(6, '0')`).
     - **`ORGANISMO`:** Mapeado desde `EFECTOR` usando `LD_config_efectores.csv` (match exacto / uppercase / `normalizeStr`).
     - **Orden:** `DNI` ASC numérico, `CODIGO_OPTIMO` ASC → asigna `NUMERO_LD_AGENTE`.
     - **Llave:** `CLAVE_LD = DNI + CODIGO_OPTIMO + ORGANISMO + NUMERO_LD_AGENTE`.
   - `AuxLDNovedadesPorImporte.csv`: Agrupa `ld.csv` por DNI sumando importes (`/api/novedades/ld-importes-dni`).

3. **Cruce de Control (`GET /api/ld-control-liq-efector` → menú "LD Control de Liq a Efector"):**
   - Base: `AuxLDLiquidacionCodigos.csv` filtrado estrictamente a `PERIODO_IMPUTADO === PERIODO_LIQUIDADO`.
   - Cruza `clave` vs `CLAVE_LD` de `AuxLdNovedades.csv` y agrega al inicio `Observacion_Liq_Novedad`:
     - Coincide `clave`: `""` (vacío).
     - No coincide `clave` y `NRO_DOCUMENTO` **no** está en `DNI` de novedades: `"No Enviado a Liquidar"`.
     - No coincide `clave` y `NRO_DOCUMENTO` **sí** está en `DNI` de novedades: `"No Enviado a Liquidar-Agente con LD"`.

---

### B. Guardias Críticas (GC)
1. **Lado Liquidación (`generateAuxGCLiquidacion()`):**
   - `AuxGCLiquidacion.csv`: Filtra `liquidaciones_unificadas.csv` por `GC_config.csv != 0`, calcula `SUMA_GC` y `CLAVE_AGRUPACION = NRO_DOCUMENTO.trimEnd() + ORGANISMO.trimEnd()`. Incluye `OBSERVACION_EPS`.
   - Vistas: `/api/gc-liquidacion`, `/api/gc-control` (`PERIODO_IMPUTADO == PERIODO_LIQUIDADO`), `/api/gc-control-retro` (`PERIODO_IMPUTADO < PERIODO_LIQUIDADO`).
2. **Lado Novedades (`generateAuxGcNovedades()`):**
   - `AuxGcNovedades.csv` (desde `gc.csv`): Mapea efector (`GC_config_efectores.csv`), marca feriado/finde (`GC_config_sdyf.csv`), valoriza con `GC_config_codigos_importes.csv` (via `CLAVEUNICA` normalizada) y arma `CLAVE = Documento + EfectorTransformado`. Regenerar esto borra `AuxGCLiquidacion.csv`.
   - Vista: `/api/novedades/gc-para-control`.
3. **Cruces GC:**
   - `GET /api/gc-liquidacion-eps` + `POST /api/gc-liquidacion-eps/save-observaciones`: Cruza liquidación vs novedades por clave, permite editar/guardar observaciones en `AuxGCLiquidacion.csv`.
   - `GET /api/gc-no-liquidados`: Detecta novedades GC sin contrapartida liquidada.

---

### C. Residentes
- **Lado Liquidación (`generateAuxResidentesLiquidacion()` → `AuxResidentesLiquidacion.csv`):**
  - Filtra `PLANTA` in `['Residentes', 'Residentes Nacionales']`, `PERIODO_IMPUTADO === PERIODO_LIQUIDADO`, `D_TRAB !== 0`.
  - **Llave de cruce con `residentes.csv` (solo `estado === 'Activo'`):** `NRO_DOCUMENTO + NIVEL[6].toUpperCase() + NIVEL[7]` vs `DNI + NIVEL`.
  - **Cálculos:** `DIFERENCIAS 003-31 = LIB_003_31 - ((bruto31 / 30) * (D_TRAB - DIAS_INASIST))` y análogo para `003-91`.
  - **Observaciones persistentes:** Clave `NRO_DOCUMENTO + '_' + NUMERO_CARGO` vía `POST /api/residentes/save-observaciones`.
- **No liquidados:** `GET /api/novedades/residentes-no-liquidados` (activos en `residentes.csv` no encontrados en liquidación).
- **Otros archivos:** `criticidad.csv` y `fortalecimiento.csv` servidos por `GET /api/novedades/:tipo`.

---

### D. Otros Módulos de Auditoría y Reportes
- **Liquidación Completa:** `/api/liquidacion-completa`, `/api/unicos-planta`, `/api/observar-importes` (anomalías en `SUELDO_MANO`, Ley 7991, aportes negativos), `/api/observar-planta`, `/api/reemplazos`.
- **Ley 100%:** `/api/ley100`, `/api/calculo-ley100`.
- **Asignaciones:** `/api/asignaciones-familiares` (regular y reemplazantes).
- **Acumulado:** `/api/preparar-acumulado` (genera `csv-unidos/AcApJub.csv`) y `/api/topes-jubilatorios`.
- **Informes / Manuales:** `/api/dashboard-info` (Dashboard e Informe Modelo), Detalle vs Detalle (cruce cliente en `public/index.html`).
- **Borrado de lotes (`DELETE`):** `/api/borrar-liquidacion`, `/api/borrar-a3`, `/api/borrar-novedad`, `/api/borrar-novedades-guardias`, `/api/borrar-novedades-residentes`.

---

## 4. Convenciones Críticas del Frontend (`public/index.html`)

Cuando se agrega una **nueva vista / submenú**, hay 4 puntos obligatorios en `public/index.html`:
1. **HTML del sidebar:** `<a href="#" id="menu-...">` (sub-items llevan `padding-left: 70px !important; font-size: 14px !important; color: #999 !important;`).
2. **Event listener:** Conectar clic a `loadDataAndRenderTable('/api/...', 'Título')` + `resetHelpIcon()` + `closeNav()`.
3. **Permisos (`SYSTEM_SCREENS`):** Registrar `{ id, label, elementId }` en su sección correspondiente y en el listado `allowedMenus` de `isSectionAllowed('liquidacion-completa-view')` (y en defaults de roles si aplica).
4. **Si es sub-acordeón de Configuración:** Agregar su `config-*` en `SYSTEM_SCREENS["Configuración"]`, en los arreglos `subConfigPerms` (3 lugares), en `configAccordions`, en el `group-*` padre (`isLdVisible` / `isAnyGcVisible`), y en `isConfigSubmenu` del modal de edición de usuarios.

---

## 5. Invalidación de Caché (`limpiarPlanillasAuxiliares()` en `server.js`)

Al cambiar configuraciones se borran automáticamente para regeneración bajo demanda:
- `csv-unidos-novedades/AuxGcNovedades.csv`
- `csv-unidos-novedades/AuxLDNovedadesPorImporte.csv`
- `csv-unidos-novedades/AuxLdNovedades.csv`
- `csv-unidos/AuxGCLiquidacion.csv`
- `csv-unidos/AuxResidentesLiquidacion.csv`
- `csv-unidos/AuxLDLiquidacionCodigos.csv`
- `csv-unidos/AuxLDLiquidacion.csv`
