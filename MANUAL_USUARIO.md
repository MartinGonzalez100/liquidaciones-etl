# Manual de Usuario - Sistema de Liquidaciones ETL

Este documento describe la funcionalidad completa del sistema de gestión, procesamiento y visualización de Liquidaciones y Novedades. Se detallan exhaustivamente las reglas y condiciones lógicas (filtros) aplicadas en cada una de las pantallas.

## 1. Módulo de Inicio (Conversión ETL)
Esta pantalla se encarga de procesar archivos Excel en bruto y unificarlos en formato CSV para su consumo rápido por parte del sistema. Es el punto de partida del flujo operativo tras haberse autenticado en la plataforma.

### 1.1 Conversión de Liquidaciones
- **Función:** Permite procesar los archivos de Liquidación.
- **Acciones Principales:**
  - **Usar carpeta local:** Procesa todos los archivos `.xlsx` y `.xls` ubicados en la carpeta `excel-a-convertir/`.
  - **Subir archivos manualmente:** Abre un diálogo para seleccionar archivos Excel.
- **Borrado de Liquidación:** Elimina de forma segura y permanente los archivos procesados para reiniciar el proceso. Se encarga de vaciar todos los archivos contenidos dentro de tres directorios: 
    - `excel-a-convertir/` (Archivos fuente originales).
    - `csv-convertido/` (Versiones transformadas).
    - `csv-unidos/` (Archivos consolidados finales como `liquidaciones_unificadas.csv`).
  - **Lotes de Liquidaciones Trabajados:** Muestra un listado histórico de los nombres de archivos procesados exitosamente. Este listado se actualiza automáticamente tras cada proceso de conversión y se limpia de forma sincronizada al ejecutar el **Borrado de Liquidación**, eliminando el archivo de registro `excel-convertidos.csv`.
  - **Borrado de A3 (Borrado Individual):** Elimina de forma selectiva únicamente los archivos correspondientes a las asignaciones A3, permitiendo regenerar el estado de las liquidaciones sin afectar al resto de lotes. Específicamente realiza:
    - Escaneo en `excel-a-convertir/` y `csv-convertido/` eliminando únicamente los archivos cuyo nombre contenga `-A3` o `- A3`.
    - Eliminación de archivos auxiliares (que contengan `AuxGC` o `AuxLD`) junto al archivo consolidado `liquidaciones_unificadas.csv` en la carpeta `csv-unidos/`.
    - Actualización automática del registro histórico `excel-convertidos.csv` (en `configuracion_parametros/`), removiendo los archivos A3 eliminados de la lista de lotes trabajados.
    - Ejecución en segundo plano de un proceso de reunificación que regenera desde cero el archivo `liquidaciones_unificadas.csv` utilizando los archivos restantes válidos en la carpeta `csv-convertido`.
- **Proceso (ETL) y Limpieza Automática:** Al hacer clic en "Iniciar Conversión y Unificación", el sistema ejecuta de forma silenciosa un **borrado automático** de liquidaciones anteriores (`csv-convertido/` y `csv-unidos/`) antes de procesar los nuevos archivos. Esto garantiza una conversión completamente limpia y previene la duplicación de datos. A diferencia del "Borrado de Liquidación" manual, este proceso automático **conserva intactos los archivos base en la carpeta `excel-a-convertir/`** para que puedan seguir siendo procesados. Los archivos leídos son luego transformados a CSV y unificados en un único archivo llamado `liquidaciones_unificadas.csv`.
- **Remoción y Comprobación Previa de Filtros en Excel:** Antes de iniciar la conversión a CSV, el procesador inspecciona todos los archivos `.xlsx` y `.xls` alojados en la carpeta `excel-a-convertir/` (excluyendo archivos temporales de bloqueo `~$`):
  - **Desfiltrado Automático:** Si algún libro u hoja posee filtros automáticos activos (`!autofilter`), filas o columnas ocultas producto de un filtrado (`!rows` y `!cols` con estado `hidden`) o rangos definidos de filtro (`_FilterDatabase`), el sistema los elimina automáticamente y guarda el archivo Excel limpio en disco conservando sus formatos numéricos. Si algún archivo se encuentra bloqueado por estar abierto en Excel u otro programa, el sistema detiene la ejecución y notifica al usuario qué archivo debe cerrar.
  - **Comprobación de Integridad sin Filtros:** Inmediatamente después de la limpieza y antes de comenzar la conversión, el sistema vuelve a verificar todos los archivos Excel en `excel-a-convertir/` para comprobar formalmente que ninguno conserve filtros activos ni filas ocultas. Solo cuando esta verificación resulta exitosa se inicia el proceso de conversión a CSV (forzando además la lectura completa de filas mediante `skipHidden: false`) y posterior unificación, asegurando el procesamiento del 100% de los registros sin omisiones.

### 1.2 Conversión de Novedades
- **Validación:** El sistema verifica que el nombre del archivo comience con ciertos prefijos válidos (`ld`, `reem`, `gc`, `residentes`, `criticidad`, `fortalecimiento`).
- **Tratamiento de Importes (Novedades LD):** Durante la limpieza de los lotes de novedades Libre Disponibilidad (`ld`), las columnas `IMPORTE_AUTORIZADO` e `IMPORTE_LIQUIDADO` son higienizadas (se eliminan símbolos monetarios o textos residuales) y convertidas rigurosamente a un formato matemático que utiliza la coma (`,`) como separador de decimales dentro del archivo `ld.csv`. Esto asegura la total compatibilidad aritmética (para su ordenamiento y cálculo) tanto dentro del visualizador web del sistema como al ser abierto en planillas de cálculo regionales (ej. Microsoft Excel en español).
- **Acción Adicional:**
  - **Borrado de Novedad:** Elimina únicamente los archivos correspondientes a las dependencias de novedades, permitiendo reiniciar el ciclo sin afectar las liquidaciones. Vacía por completo:
    - `excel-a-convertir-novedades/` (Archivos origen de novedades).
    - `csv-unidos-novedades/` (Lotes e informes generados).
  - **Borrar Novedades de Guardias (Borrado Individual):** Elimina de forma selectiva únicamente las novedades de Guardias Críticas, permitiendo reiniciar ese flujo de manera individual. Vacía de manera específica:
    - En la carpeta `excel-a-convertir-novedades/` cualquier archivo de entrada de novedades que comience con el prefijo `gc` (ej. `gc.xlsx`, `gc_periodo.xls`).
    - En la carpeta `csv-unidos-novedades/` los archivos unificados y auxiliares de guardias: `gc.csv` y `AuxGCNovedades.csv`.
    - En el archivo de registro `excel-convertidos-novedades.csv` (ubicado en `configuracion_parametros/`), se filtran y eliminan las referencias a los archivos procesados de Guardias. Si no quedan elementos tras el filtrado, se remueve el archivo CSV para indicar la ausencia de lotes de novedades.
  - **Borrar Novedades de Residentes (Borrado Individual):** Elimina de forma selectiva únicamente las novedades de Residentes, para limpiar este flujo. Vacía:
    - Archivos base que comiencen con `residentes` en `excel-a-convertir-novedades/`.
    - Los archivos consolidados `residentes.csv` y `AuxResidentesNovedades.csv` de `csv-unidos-novedades/`.
    - Elimina automáticamente el archivo de control `AuxResidentesLiquidacion.csv` de la carpeta `csv-unidos/`.
    - Actualiza el historial `excel-convertidos-novedades.csv` quitando los lotes de residentes.
  - **Lotes de Novedades Trabajadas:** Listado que rastrea los archivos de novedades integrados al sistema. Al igual que en liquidaciones, este panel se actualiza en tiempo real tras la carga y se vacía automáticamente al realizar el **Borrado de Novedad** (o se actualiza parcialmente al realizar el **Borrado Individual** de guardias o residentes), eliminando/modificando el archivo `excel-convertidos-novedades.csv`.

---

## 2. Menú de Procesos (Barra Lateral)
Aquí se encuentra la navegación principal hacia los reportes analíticos de los datos unificados. La interfaz utiliza un sistema de **acordeones interactivos** que agrupan los submenús por categorías lógicas. Al pasar el ratón sobre cada categoría, se desplegarán suavemente sus respectivas opciones.

- **Botón de Menú Flotante:** La aplicación cuenta con un botón de menú anclado de forma fija en la esquina superior izquierda de la pantalla. Este control sigue dinámicamente al usuario mientras realiza "scroll" hacia abajo o a la derecha, garantizando el acceso permanente a la barra de navegación desde cualquier área de lectura sin necesidad de regresar al tope de la página.

- **Ajuste de Control de Navegación (Visibilidad y Acceso):** Para poder interactuar con los diferentes módulos y reportes de la barra lateral, es **requisito obligatorio** que el sistema cuente con lotes de liquidaciones trabajados y lotes de novedades trabajadas de forma simultánea.
  - Si falta alguno de los dos tipos de lotes (o ambos), la barra lateral ocultará automáticamente todos los accesos a los demás menús, submenús y acordeones de configuración, dejando únicamente visible el enlace de **Inicio (Conversión)**. Adicionalmente, el menú mostrará un mensaje de advertencia visual para informar de forma clara al usuario que es necesario cargar ambos lotes para desbloquear el resto de las secciones.
  - Asimismo, se restringe el acceso programático a cualquier otra sección; si los lotes son borrados mientras se visualiza un reporte, el sistema redirige automáticamente al usuario a la pantalla de **Inicio (Conversión)**. Los programadores conservan acceso a la Gestión de Usuarios en caso de ser necesario.

### 2.1 Controles Manuales
#### Detalle vs Detalle
- Módulo en desarrollo para visualización y comparación de detalles.

### 2.2 Informes
#### Informe de Liquidación (Dashboard)
- Es el cuadro de mando principal basado en gráficos y tablas agregadas por diferentes categorías: Planta, Área, Organismo, Reemplazos y configuraciones combinadas (LD, GC).
- **Filtros de Período (Botones Superiores - Aplica a todos los gráficos):**
  - **Todos:** Los gráficos y sumas procesan el 100% de la base.
  - **Mensuales:** Filtra y suma únicamente los registros donde `PERIODO_IMPUTADO` **es igual** a `PERIODO_LIQUIDADO`.
  - **Retroactivos:** Filtra y suma únicamente los registros donde `PERIODO_IMPUTADO` **es diferente** a `PERIODO_LIQUIDADO`.
- **Modo Editor:** Haciendo clic en "Editar Informe" se habilita un panel lateral derecho para arrastrar, redimensionar e inyectar texto a la impresión en PDF.
- **Reporte Especial Interno (Distribución de Area 1):** Un listado particular que extrae exclusivamente a los empleados donde `Area2 = 'A1'`, agrupando el costo laboral total y el conteo por componente de `PLANTA`.

#### Informe de Gestión (Actualmente oculto)
- Muestra un reporte tabulado diseñado para emular el PDF modelo "Informe de Gestión Interna".
- **Filtros Fijos:**
  - Hoja Área 1: Filtra registros con `Area2 = 'A1'`.
  - Hoja Área 26: Filtra registros con `Area2 = 'A26'`.
  - Hoja Área 27: Filtra registros con `Area2 = 'A27'`.
  - Hoja Área 3: Filtra registros con `Area2 = 'A3'`.
  - Hoja Retroactivos: Filtra registros donde `PERIODO_IMPUTADO != PERIODO_LIQUIDADO`.

### 2.3 Liquidación Completa
Muestra una tabla masiva utilizando *DataTables* con **todos** los registros encontrados en `liquidaciones_unificadas.csv`, permitiendo visualizar el padrón completo sin exclusiones.
- **Filtros UI (Buscador universal):** Permite filtrar cualquier palabra clave en tiempo real.
- **Filtros de Período (Botones Superiores):**
  - **Todos:** Muestra el universo de datos completo, sin aplicar ninguna exclusión.
  - **Mensual:** Filtra la tabla mostrando **únicamente** los registros en los que el campo `PERIODO_IMPUTADO` coincide de forma exacta con el `PERIODO_LIQUIDADO`.
  - **Retroactivo:** Filtra la tabla mostrando **únicamente** los registros en los que el campo `PERIODO_IMPUTADO` es **diferente** al `PERIODO_LIQUIDADO`.

#### Unicos de Planta
- Extrae de manera deduplicada los registros de personal de planta, mostrando únicamente el cargo más alto por cada agente (DNI).
- **Filtro de Planta:** Solo procesa los registros de `Permanente Interino`, `Permanente Titular`, `Transitorios`, `Residentes`, `Residentes Nacionales`, `RetVol2024-Permanente Titular` y `RetVol2024-Permanente Interino`.
- **Filtro Lógico:** Exige que los días trabajados sean mayores a cero (`D_TRAB > 0`) y que corresponda a liquidaciones del mes actual (`PERIODO_IMPUTADO == PERIODO_LIQUIDADO`).

#### Observar por Importes
- Filtra directamente de la base de datos casos que requieren auditoría humana por posibles anomalías e incoherencias financieras.
- **Filtros Lógicos de Consulta (Un agente aparece si cumple AL MENOS UNA de estas alertas):**
  1. Sueldo Neto Anómalo: `SUELDO_MANO` (o líquido) es negativo/muy bajo (`< 50000.00`) **O BIEN** desproporcionado (`> 6000000.00`).
  2. Ley 7991 en negativo: El saldo del campo `LIQUIDO_LEY7991` tiene un importe negativo (`< 0.00`).
  3. Aportes Jubilatorios en negativo: El importe base (`ApjLabelPer`) es negativo (`< 0.00`).
  4. Obra Social en negativo: El importe base (`ObSocPer`) resulta negativo (`< 0.00`).

#### Observar por Planta
- Detecta incoherencias entre la designación en el nomenclador de origen (`PLANTA`) y el área final del empleado (`Area2`).
- **Filtros Lógicos de Consulta (Un agente aparece si cumple alguna inconsistencia):**
  1. **Inconsistencia de Reemplazos en A1:** Se lista al empleado si su columna `Area2` indica **A1**, pero su tipo de `PLANTA` indica que es un reemplazo precario: `Reemplazante no permanente` o `Reemplazante no permanente-LD`.
  2. **Inconsistencia de Personal Estable/Hospitalario en A3:** Se lista al empleado si su columna `Area2` indica **A3**, pero su designación (`PLANTA`) es netamente de carrera u hospitalaria: `Transitorios`, `Permanente Interino`, `Permanente Titular`, `Residentes`, o `Residentes Nacionales`.

#### Control GC Liquidacion a Eps
- **Lógica:** Combina la base mensual de *GC Para Control* con los datos de *Novedades GC Para Control*. Realiza un cruce por el campo `CLAVE_AGRUPACION` (DNI + Efector) contra la `clave` de Novedades.
- **Columnas añadidas:** Muestra `Importes_Eps` con la suma de los montos cargados en Novedades, y `Control`, que calcula la diferencia exacta (`SUMA - Importes_Eps`). Si un agente en liquidación no posee novedades cargadas, su valor en `Importes_Eps` asume un 0.
- **Control Interactivo (OBSERVACION):** Una columna inicializada de forma inteligente y editable. El sistema evalúa dinámicamente el campo de control para inyectar una alerta inicial: "Verificado" (si Control es 0), "Verificar Liquidado de Mas" (si Control es > 0) y "Verificar Liquidado de Menos" (si Control es < 0). El usuario puede modificar libremente el texto de cada celda a través del input interactivo y guardar estas anotaciones de manera persistente en `AuxGCLiquidacion.csv` mediante el botón superior "Guardar Observaciones". El contenido actual de estas observaciones (incluidas las que no se hayan guardado en el servidor) también se incluirá correctamente al realizar exportaciones a Excel, PDF o Copiar. Además, este registro se limpia de manera automática, eliminando todas las observaciones anteriores guardadas, cada vez que se ejecutan los procesos de borrado y regeneración de novedades o liquidaciones, asegurando así que los controles de un nuevo ciclo partan desde cero sin arrastrar anotaciones previas.

#### Control GC No Liquidados
- **Lógica:** Identifica aquellas Novedades que NO fueron procesadas o liquidadas en el sistema contable final. Compara la `clave` de "Novedades GC Para Control" con las claves liquidadas `CLAVE_AGRUPACION` de "GC Para Control", y visualiza exclusivamente aquellas novedades huérfanas (sin contrapartida en las liquidaciones mensuales).

#### Reemplazos
- Utiliza el filtro que extrae aquellos empleados cuya `PLANTA` corresponda a reemplazos (ej: `Reemplazante no permanente` o `Reemplazante no permanente-LD`), agrupándolos por Nivel Educativo y Organismo/Efector.

#### LD Liquidación
- Utiliza combinaciones configurables. El sistema intercepta las columnas contables específicas que el usuario ha mapeado a "Libre Disponibilidad" durante la pestaña de Configuración (`LD_config.csv`) para integrarlas al cálculo final, filtrando aquellos agentes que posean al menos un concepto con importe distinto de cero y proyectando los 33 campos base junto con los conceptos de LD. Genera automáticamente de forma física el archivo `AuxLDLiquidacion.csv` ordenado numéricamente por `NRO_DOCUMENTO` (ASC) y `PERIODO_IMPUTADO` (DESC) si no existe.

##### LD Codigos Separados
- (Submenú de LD Liquidación) Genera y visualiza códigos separados tomando como origen directo el archivo `AuxLDLiquidacion.csv` (el cual ya contiene filtrados y trabajados los conceptos de Libre Disponibilidad), persistiendo el resultado físicamente en `AuxLDLiquidacionCodigos.csv` dentro de la carpeta `csv-unidos/`.

- **Lógica de Obtención y Armado de `AuxLDLiquidacionCodigos.csv`:**
  El propósito lógico de este proceso es **despivotar y normalizar** los registros ya trabajados en `AuxLDLiquidacion.csv`. Dado que en `AuxLDLiquidacion.csv` los conceptos de Libre Disponibilidad de un agente se ubican horizontalmente en distintas columnas, el sistema los transforma en registros individuales verticales (una fila por cada código liquidado) para poder auditarlos frente a las novedades autorizadas:

  1. **Origen de Datos (`AuxLDLiquidacion.csv`):**
     - Parte directamente de los registros estructurados en `AuxLDLiquidacion.csv`, donde ya se encuentran proyectados los campos del agente y todas las columnas de conceptos de Libre Disponibilidad.

  2. **Barrido de Columnas y Despivotado a Filas Individuales:**
     - El sistema recorre cada fila de `AuxLDLiquidacion.csv` e inspecciona horizontalmente sus columnas buscando aquellos conceptos que contengan las secuencias identificadoras de Libre Disponibilidad (`003_`, `031`, `032` o `033`), o bien cuyos últimos 6 caracteres correspondan a los códigos especiales `003G46`, `031G46`, `003G47` y `031G47`.
     - **Exclusión de Columnas Satélite:** Las columnas `LIB_032_34` y `LIB_033_34` **no generan un registro de código por sí solas**; se omiten como generadoras directas.
     - **Consolidación Aritmética (Absorción de Adicionales):**
       - Si la columna evaluada es `LIB_003_34`, el sistema busca en esa misma fila de `AuxLDLiquidacion.csv` el valor de `LIB_032_34` y lo suma al importe: `Importe = LIB_003_34 + LIB_032_34`.
       - Si la columna evaluada es `LIB_031_34`, el sistema busca en esa misma fila de `AuxLDLiquidacion.csv` el valor de `LIB_033_34` y lo suma al importe: `Importe = LIB_031_34 + LIB_033_34`.
     - **Criterio de Generación por Importe:**
       - Para los conceptos generales (`003_`, `031`, `032`, `033`), se emite una nueva fila individual únicamente si el importe consolidado resulta estrictamente mayor a cero (`> 0`).
       - **Regla para Códigos `003G46`, `031G46`, `003G47` y `031G47`:** Cuando los últimos 6 caracteres de la columna correspondan a cualquiera de estos cuatro códigos y su importe sea **distinto de cero (`!== 0`)**, también generan su registro individual en `AuxLDLiquidacionCodigos.csv` asignando como `Codigo_Optimo` el valor `003G46`, `031G46`, `003G47` o `031G47` según corresponda.

  3. **Derivación y Formateo de `Codigo_Optimo`:**
     - **Limpieza:** Se eliminan los espacios en blanco del nombre técnico de la columna evaluada (ej. `LIB 003_34` $\rightarrow$ `LIB_003_34`).
     - **Extracción de Cadena:** Se extraen de forma estricta los **últimos 6 caracteres** del nombre de la columna mediante `.slice(-6)`.
     - **Sustitución de Separador:** Se reemplaza cualquier guion bajo (`_`) por un guion medio (`-`), estandarizando el código a 6 caracteres (ej. formato `XXX-YY`).
     - *Ejemplos prácticos:*
       - Columna `LIB_003_34` $\rightarrow$ últimos 6 caracteres `003_34` $\rightarrow$ reemplaza `_` por `-` $\rightarrow$ `Codigo_Optimo`: `003-34`.
       - Columna `LIB_031_34` $\rightarrow$ últimos 6 caracteres `031_34` $\rightarrow$ reemplaza `_` por `-` $\rightarrow$ `Codigo_Optimo`: `031-34`.
       - Columna `LIB_032_95` $\rightarrow$ últimos 6 caracteres `032_95` $\rightarrow$ reemplaza `_` por `-` $\rightarrow$ `Codigo_Optimo`: `032-95`.
       - Columna `LIB_003_38` $\rightarrow$ últimos 6 caracteres `003_38` $\rightarrow$ reemplaza `_` por `-` $\rightarrow$ `Codigo_Optimo`: `003-38`.
     - **Homologación con Novedades LD:** Este código estandarizado de 6 caracteres es equivalente al campo `CODIGO_OPTIMO` generado en Novedades LD (`AuxLdNovedades.csv`), permitiendo el cruce exacto entre ambos archivos.
     - **Asignaciones Complementarias:** Se guarda el `Importe_Optimo` redondeado a dos decimales (`.toFixed(2)`) y un contador secuencial local (`numero_Copia = 1, 2, ...`) que numera cada código extraído dentro de un mismo registro de `AuxLDLiquidacion.csv`.

  4. **Ordenamiento Determinístico Previo:**
     - Todos los registros desglosados se ordenan bajo dos criterios estrictos:
       1. Primer nivel: `NRO_DOCUMENTO` numéricamente ascendente (`parseInt(docA) - parseInt(docB)`).
       2. Segundo nivel (desempate): `Codigo_Optimo` en orden alfabético/ascendente (`localeCompare`).

  5. **Numeración Secuencial por Agente y Armado de la `clave`:**
     - Se recorre la lista ordenada controlando el cambio de documento (`currentDoc`):
       - Si el registro pertenece al mismo `NRO_DOCUMENTO`, el contador `numero_ld_agente` se incrementa en 1.
       - Si cambia el `NRO_DOCUMENTO`, el contador `numero_ld_agente` se reinicia en 1.
     - **Asignación de `Codigo_para_clave`:** Se consulta la tabla de equivalencias de códigos normatizados (`LD_config_Conv_Codigo.csv`) buscando por `Codigo_Optimo` para asignar a cada registro su respectivo `Codigo_para_clave` normalizado.
     - **Construcción de la Llave Única:** Se conforma la columna `clave` concatenando sin espacios:
       `clave = NRO_DOCUMENTO + Codigo_para_clave + ORGANISMO + numero_ld_agente`

  6. **Estructuración y Persistencia Final:**
     - Se colocan al inicio las seis columnas de control (`clave`, `Codigo_Optimo`, `Importe_Optimo`, `numero_Copia`, `numero_ld_agente`, `Codigo_para_clave`) seguidas de todas las columnas provenientes de `AuxLDLiquidacion.csv`, y se guarda físicamente el archivo `csv-unidos/AuxLDLiquidacionCodigos.csv`.

##### LD Control de Liq a Efector
- **Función:** Vista de auditoría cruzada entre las liquidaciones desglosadas por código y las novedades autorizadas por los efectores, permitiendo identificar conceptos liquidados sin respaldo en las novedades o con inconsistencias en el efector asignado.
- **Origen de Datos:** Toma como base los registros de `AuxLDLiquidacionCodigos.csv` (en `csv-unidos/`) y los cruza en memoria contra `AuxLdNovedades.csv` (en `csv-unidos-novedades/`).
- **Filtro de Período Inicial:**
  - Se procesan exclusivamente los registros de `AuxLDLiquidacionCodigos.csv` donde el período imputado coincide con el período liquidado (`PERIODO_IMPUTADO === PERIODO_LIQUIDADO`), omitiendo registros retroactivos para focalizar el control en el mes en curso.
- **Columna de Control (`Observacion_Liq_Novedad`):**
  - Se inserta al inicio de la tabla (primera columna) y se determina mediante las siguientes reglas:
    1. **Cruce por Clave:** Se compara el campo `clave` del registro de liquidación contra `CLAVE_LD` del archivo de novedades.
       - Si existe coincidencia exacta: el campo queda **vacío (`""`)**, indicando que la liquidación cuenta con su novedad autorizada idéntica en código, efector y secuencia.
    2. **Cruce Secundario por DNI:** Si no existe coincidencia por clave, se asigna inicialmente `"No Enviado a Liquidar"` y se evalúa si el agente (`NRO_DOCUMENTO`) figura en la columna `DNI` de `AuxLdNovedades.csv`:
       - **Si el DNI coincide en novedades:** Se concatena `"-Agente con LD"`, resultando en la observación: `"No Enviado a Liquidar-Agente con LD"`. Esto alerta que el profesional tiene conceptos de Libre Disponibilidad informados en novedades pero difiere en efector, secuencia o código con respecto a lo liquidado.
       - **Si el DNI no figura en novedades:** Permanece como `"No Enviado a Liquidar"`, señalando que no existe registro de Libre Disponibilidad para ese agente en las novedades del período.

#### GC Liquidación
- Similar a LD, el sistema intercepta las columnas contables específicas que el usuario ha mapeado a "Guardias Críticas" durante la pestaña de Configuración e integrarla al cálculo final.

#### GC Para Control
- **Filtro:** Registros donde `PERIODO_IMPUTADO` == `PERIODO_LIQUIDADO`.
- **Lógica:** Agrupa por `CLAVE_AGRUPACION` y muestra la suma total de `SUMA_GC` como la columna **SUMA**.

#### GC Para Control Retro
- **Filtro:** Registros donde `PERIODO_IMPUTADO` < `PERIODO_LIQUIDADO`.
- **Lógica:** Agrupa por `CLAVE_AGRUPACION` y suma los montos retroactivos de GC.

#### Residentes
- **Filtro:** Utiliza un filtro exacto donde la columna `PLANTA` debe ser `Residentes` o `Residentes Nacionales`.
- **Generación de la Tabla:** Esta tabla es procesada dinámicamente por la API del sistema (`/api/residentes`). El proceso consiste en:
  1. Leer el archivo unificado de liquidaciones (`liquidaciones_unificadas.csv`).
  2. Filtrar todos los registros asegurando que la columna `PLANTA` sea estrictamente igual a `Residentes` o `Residentes Nacionales`.
  3. Realizar una **proyección de columnas**, donde solo se envían al panel de visualización frontal (frontend) los campos esenciales estandarizados del sistema (por ejemplo, identificación, labor, periodos y totales financieros).
  4. Los datos son expuestos finalmente a través de DataTables para su correcta exploración visual.

#### Control Residentes de Liquidacion a Novedades
- **Filtro:** Procesa y cruza los registros de planta `Residentes` y `Residentes Nacionales` con los datos mensuales de novedades de Residentes. Para optimizar el control, solo se consideran los registros de planta que cumplan simultáneamente con:
  - `PERIODO_IMPUTADO` = `PERIODO_LIQUIDADO`
  - `D_TRAB` diferente de 0
- **Generación y Lógica Auxiliar:**
  - El sistema verifica la existencia del archivo `AuxResidentesLiquidacion.csv` en la carpeta `csv-unidos`. Si no existe, lo crea de forma dinámica.
  - Cruza la información de liquidaciones con el archivo de novedades (`residentes.csv`) utilizando una llave altamente específica. Desde las liquidaciones toma el `NRO_DOCUMENTO` y le anexa el carácter 7 (en mayúscula) y el carácter 8 de la columna `NIVEL` (creando, por ejemplo, `38023219A5`). Esta llave generada se cruza contra la concatenación del `DNI` y el `NIVEL` extraídos directamente de las novedades. Únicamente se realiza el cruce con aquellas novedades donde la columna `estado` sea exactamente igual a `Activo`.
  - Calcula las columnas:
    - **BRUTO 003-31:** Importe obtenido de la columna `ImporteEscalaCriticidad003_31` de novedades de Residentes.
    - **DIFERENCIAS 003-31:** Calculado como `LIB_003_31 - ((BRUTO 003-31 / 30) * (D_TRAB - DIAS_INASIST))`.
    - **BRUTO 003-91:** Importe obtenido de la columna `ImporteEscalaForta003_91` de novedades de Residentes.
    - **DIFERENCIAS 003-91:** Calculado como `LIB_003_91 - ((BRUTO 003-91 / 30) * (D_TRAB - DIAS_INASIST))`.
    - **OBSERVACION:** Un campo de entrada de texto editable. Si no existe una coincidencia de novedad activa para el residente, se inicializa automáticamente con el valor `"01-No Encontrado en Novedades de Residentes"`. En caso de que sí exista coincidencia, se inicializa con el valor por defecto `"Obs-"`. Permite cargar y guardar observaciones de forma manual preservando modificaciones personalizadas. A nivel interfaz, esta columna está optimizada para permitir el **ordenamiento alfabético y filtrado** preciso, a pesar de contener elementos interactivos de texto.
  - Las nuevas columnas se sitúan al inicio de la tabla (antes de `NIVEL`).
  - **Persistencia:** Al presionar el botón "Guardar Observaciones" situado en la barra de título, los cambios ingresados en la columna `OBSERVACION` se guardan directamente en el archivo `AuxResidentesLiquidacion.csv` en el servidor, manteniéndose para futuras cargas de la vista.

#### Residentes No Liquidados
Este reporte, accesible desde el submenú de Novedades Residentes, permite visualizar la discrepancia inversa del cruce: los agentes que se encuentran detallados en el archivo de Novedades de Residentes pero que **no aparecen** en el archivo unificado de liquidaciones.
- **Filtro y Generación:**
  - Extrae de la base de novedades (`residentes.csv`) todos los registros cuyo estado sea explícitamente `Activo`.
  - Construye la llave de cruce idéntica al módulo de control: `DNI` anexado al `NIVEL` (en Novedades) versus `NRO_DOCUMENTO` anexado al carácter 7 (en mayúscula) y carácter 8 del `NIVEL` (en Liquidaciones).
  - Devuelve íntegramente la fila cruda de la novedad del residente para todos aquellos agentes activos cuya llave **no** se encuentre en el listado de residentes liquidados del periodo actual (con `D_TRAB !== 0`).

### 2.4 Ley 100%
#### Calculo de ley 100%
- Realiza una simulación predictiva de jubilaciones para aquellos agentes que están en condiciones de percibir la Ley 100% pero que aún no la tienen liquidada. Aplica los siguientes filtros concurrentes (lógica `AND`):
  1. El empleado corresponde a las zonas contables `A1`, `A26` o `A27` (`Area2`).
  2. El periodo imputado debe coincidir exactamente con el periodo liquidado (`PERIODO_IMPUTADO == PERIODO_LIQUIDADO`).
  3. No debe pertenecer a plantas precarias de reemplazos (`PLANTA` distinta de `Reemplazante no permanente` y `Reemplazante no permanente-LD`).
  4. **No** debe estar cobrando la Ley 100% actualmente (el importe en `AP100_090_54` y `APP_090_55` debe ser igual a cero o nulo/vacío).
  5. Su antigüedad calculada (`ANTIGUEDAD`) debe ser mayor o igual al parámetro numérico de Antigüedad mínima (ej. 30 años).
  6. La edad se calcula dinámicamente frente a la "Fecha de Cálculo" seleccionada. Si es mujer (`Sexo = F`), debe alcanzar o superar la `Edad F` ingresada (típicamente 60). Si es hombre (`Sexo = M`), debe alcanzar o superar la `Edad M` ingresada (típicamente 65).
  7. Se aplica una deduplicación, de forma que si un agente tiene múltiples cargos, solo se proyecta el de mayor `NUMERO_CARGO`.

### 2.5 Asignaciones
- Módulo dedicado a mostrar reportes de los agentes que perciben Asignaciones Familiares, extrayendo los datos de la liquidación unificada basándose en reglas estrictas de periodo y tipo de planta.
- **Filtros Base Universales:** Solo se toman en cuenta aquellos registros donde el monto liquidado de la asignación sea distinto de cero (`ASIG_FAM <> 0`), que además reporten días trabajados (`D_TRAB > 0`), y cuya planta de origen no sea explícitamente `Reemplazante no permanente-LD`.

#### Asignaciones Familiares
- Aplica los filtros base.
- **Lógica de Periodos:** Para todos los agentes, se requiere que el periodo imputado y el liquidado sean exactamente iguales. La única excepción a esta regla aplica a la planta de `Reemplazante no permanente`, donde el sistema también autoriza mostrar registros cuyo periodo imputado pertenezca a exactamente un mes anterior al periodo liquidado.

#### Asignaciones Familiares - Reemp
- Replica exactamente las lógicas del submenú principal, pero añade un filtro forzoso donde la planta del agente debe ser estrictamente `Reemplazante no permanente`.

### 2.6 Acumulado Aporte Jub.
#### Topes de Ap. Jubilatorios
- Visualización y filtrado sobre los aportes jubilatorios y sus límites respectivos establecidos por normativa.

### 2.7 Novedades Mensuales
- **Función:** Es un módulo dedicado exclusivamente a la visualización y control de las novedades cargadas al sistema (Guardias Críticas, Residentes, etc.), listándolas por categoría.
- **Resumen:** Haciendo clic en el menú principal "Novedades Mensuales", se despliega una vista de resumen mostrando un listado de todos los archivos (lotes generados) a partir de los documentos Excel de novedades que fueron previamente subidos y procesados.

#### Novedades GC
- Despliega una tabla consolidada con toda la información pertinente a Guardias Críticas subida por novedad.

#### Novedades GC Para Control
- Muestra los datos del archivo auxiliar `AuxGcNovedades.csv`, pero de forma **agrupada por la columna `clave`** (Documento + EfectorTransformado). La columna de `importe_guardia` representa la sumatoria total calculada para dicha clave, facilitando el cruce visual y algorítmico contra el sistema de Liquidaciones.
- **Funcionamiento y Limpieza de Datos:** Para evitar errores de visualización, el sistema detecta saltos de línea (`Enter`) en celdas y los reemplaza por espacios. Además, normaliza textos para prevenir errores de parsing.
- **Proceso de Generación y Cálculos de AuxGcNovedades:** Se genera a partir de `gc.csv`. Normaliza `EfectorTransformado` y calcula `clave_importe` usando indicadores como SDYF. Luego aplica tarifas desde `GC_config_codigos_importes.csv` (en caso de existir códigos duplicados en el archivo de configuración, el sistema respetará y asignará siempre el primer importe que encuentre leyendo desde arriba hacia abajo).
- **IMPORTANTE SOBRE FECHAS SDYF:** Para que el cálculo asigne correctamente si un día es "S,DYF" o "LAV", el año de las fechas en las novedades de `gc.csv` debe coincidir exactamente con el año configurado en `GC_config_sdyf.csv`. Si el archivo de novedades tiene fechas del año 2025 y la configuración de SDYF está hecha para el año 2026, el cruce fallará y el sistema generará "LAV" incluso para fines de semana. Es indispensable asegurar que el archivo `GC_config_sdyf.csv` tenga cargadas las fechas del mismo año que se va a procesar.

#### Novedades LD
- Expone los datos de `ld.csv`, listando de forma directa las novedades procesadas para Libre Disponibilidad.
- **Filtros por Modalidad:** La interfaz habilita tres botones especiales en la barra superior para facilitar su lectura:
  - **Todos:** Lista completa de registros.
  - **Mensual:** Filtra y muestra aquellos registros cuya primera letra de la columna `MODALIDAD` sea "A" o "C" (sin distinguir mayúsculas/minúsculas).
  - **Retroactivo:** Filtra y muestra aquellos registros cuya primera letra de la columna `MODALIDAD` sea "R" (sin distinguir mayúsculas/minúsculas).

#### Novedades LD Importes Por DNI
- Expone un informe agrupado y sumarizado a partir del archivo de Novedades de Libre Disponibilidad (`ld.csv`), consolidando y guardando los resultados físicamente en el archivo `AuxLDNovedadesPorImporte.csv`.
- **Filtros de Negocio Aplicados:** Para ser incluido en la sumarización, cada registro debe cumplir de forma simultánea con las siguientes tres condiciones:
  - El valor en la columna `ESTADO` debe ser "aprobado".
  - El valor numérico de la columna `DIAS EPS` debe ser mayor a 0.
  - La columna `MODALIDAD` debe contener exactamente "CONTINUIDAD" o "ALTA".
- **Agrupación y Cálculos:** Agrupa todos los registros válidos utilizando el `DNI` como clave unívoca y calcula la sumatoria acumulada de la columna `IMPORTE LIQUIDADO`, presentándola en el campo `SUMA_IMPORTE` junto con el apellido y nombre del agente.

#### Novedades LD con Clave
- (Submenú de Novedades LD) Muestra y expone la planilla auxiliar con clave generada a partir de las novedades de Libre Disponibilidad (`AuxLdNovedades.csv`).
- Expone y genera físicamente el archivo auxiliar consolidado `AuxLdNovedades.csv` dentro de la carpeta `csv-unidos-novedades/` a partir de `ld.csv`.
- **Estructura y Nuevas Columnas (Orden de Dependencia):** Conserva todas las columnas del archivo original `ld.csv` incorporando al inicio cuatro columnas clave de control y una columna de homologación al final:
  - `CLAVE_LD`: Ubicada al inicio, conformada por la unión estricta sin espacios de `DNI`, `CODIGO_OPTIMO`, `ORGANISMO` y `NUMERO_LD_AGENTE`.
  - `CODIGO_OPTIMO`: Derivado del valor de `TIPO LD`. Si posee una longitud de 5 caracteres se le añade 1 cero adelante (`0`), y si posee una longitud de 4 caracteres se le añaden 2 ceros adelante (`00`), estandarizando su longitud a 6 caracteres (ej. `003-38`, `032-95`).
  - `IMPORTE_OPTIMO`: Réplica directa del monto consignado en la columna `IMPORTE LD`.
  - `NUMERO_LD_AGENTE`: Contador general de códigos para un mismo agente (`DNI` / `NRO_DOCUMENTO`), que se incrementa correlativamente de a 1 por cada registro generado y se reinicia automáticamente en 1 al cambiar de documento.
  - `ORGANISMO`: Ubicada al final de la estructura, extrae de manera óptima el valor homologado del efector a partir del cruce de `EFECTOR` contra el archivo `LD_config_efectores.csv` (columna `NUEVO EFECTOR`).
- **Regla de Ordenamiento Previo:** Antes de calcular el contador de `NUMERO_LD_AGENTE` y conformar la `CLAVE_LD`, el conjunto de datos se ordena numéricamente de forma ascendente por `DNI` (ASC) y, como segundo criterio, por `CODIGO_OPTIMO` (ASC), garantizando consistencia determinística para cruces de auditoría.
- **Filtros por Modalidad:** Al igual que en Novedades LD, la interfaz provee tres botones de filtrado rápido en la barra superior:
  - **Todos:** Muestra el universo completo de novedades con clave.
  - **Mensual:** Filtra y muestra aquellos registros cuya columna `MODALIDAD` inicie con "A" o "C" (Altas y Continuidades).
  - **Retroactivo:** Filtra y muestra aquellos registros cuya columna `MODALIDAD` inicie con "R" (Retroactivos).

#### Novedades Residentes
- Despliega el listado completo de los registros contenidos en el archivo `residentes.csv`. Este reporte es dinámico y muestra toda la información biográfica, administrativa y de haberes de la planta de Residentes procesada.
- **Campos Detallados Clave:**
  - **DNI / Apellido y Nombre:** Identificación unívoca del agente.
  - **ORGANISMO:** Efector asignado.
  - **RESIDENCIA / MODALIDAD:** Especialidad en formación y tipo de beca/residencia.
  - **Resolución / DescrpResol:** Datos del acto administrativo (altas, promociones, reasignaciones).
  - **Importe Escala Criticidad 003-31:** Monto asignado por criticidad.
  - **Importe Escala Forta. 003-91:** Monto asignado por fortalecimiento.

#### Residentes - Criticidad
- Muestra específicamente el detalle de los datos correspondientes a la categoría de Criticidad, extrayendo los datos del archivo `criticidad.csv`. Este reporte se enfoca en los montos y escalas de criticidad aplicados a los residentes.
- **Campos Detallados Clave:**
  - **DNI / Apellido y Nombre:** Identificación unívoca del agente.
  - **ORGANISMO:** Efector asignado.
  - **RESIDENCIA / MODALIDAD:** Especialidad en formación y tipo de beca/residencia.
  - **Escala / Tipo Escala / Escala Criticidad:** Parámetros de categorización que determinan el nivel de criticidad.
  - **Importe Escala Criticidad 003-31:** Monto asignado por el concepto de criticidad.

#### Residentes - Fortalecimiento
- Muestra el detalle de los complementos de Fortalecimiento a partir del archivo `fortalecimiento.csv`. Este reporte detalla las asignaciones adicionales orientadas al fortalecimiento de las residencias.
- **Campos Detallados Clave:**
  - **DNI / Apellido y Nombre:** Identificación unívoca del agente.
  - **ORGANISMO:** Efector asignado.
  - **RESIDENCIA / MODALIDAD:** Especialidad en formación y tipo de beca/residencia.
  - **Clave 003-91:** Código o clave identificatoria del complemento.
  - **Importe Escala Forta. 003-91:** Monto asignado por fortalecimiento.

---

## 3. Configuración del Sistema
Esta sección es el "cerebro" del sistema, donde se definen las reglas de negocio que transforman los datos crudos en información analítica. El acceso a cada uno de sus submenús está regulado de manera individual a través del sistema de permisos de usuario.

Toda la vista de esta sección posee un diseño centrado con un ancho máximo de `1000px` para optimizar su legibilidad en pantallas de gran tamaño. Visualmente, el sistema se organiza en la siguiente estructura:
- **Configuración de Paletas de Colores:** Situada en el nivel superior de manera independiente.
- **Grupo Libre Disponibilidad:** Agrupa las configuraciones que tienen relación con esta área contable ("Configuración de Libres Disponibilidad", "Configuración de LD Efectores" y "Configuración de LD Códigos Normatizados").
- **Grupo Guardias Críticas:** Agrupa todas las configuraciones específicas del módulo ("Configuración de Guardias Críticas", "Efectores Guardias Críticas", "Códigos Guardias Críticas Importes" y "Fines de Semana y Feriados"). Para facilitar la gestión del calendario de fines de semana y feriados (SDYF), el contenido interno de este sub-acordeón se visualiza en una sección compacta con un ancho máximo del `30%` y centrada en pantalla.
- **Grupo Asignaciones:** Agrupa las configuraciones vinculadas a este rubro (como "Asignaciones A3").

Los acordeones principales agrupan a las configuraciones individuales mediante una jerarquía de doble acordeón (acordeón dentro de acordeón). Por defecto, todos los grupos principales y sub-acordeones se cargan colapsados para una experiencia visual limpia.

### 3.1 Temas Visuales y Paletas de Colores
- **Función:** Permite al usuario personalizar la experiencia visual de toda la plataforma web. Esta configuración afecta a tablas, dashboards, barra de navegación y fondos, guardando la preferencia de manera persistente en la memoria local del navegador.
- **Opciones Disponibles:**
  - **Normal:** Interfaz gráfica base con diseño plano tradicional de alto contraste.
  - **Pro:** Diseño moderno (estilo SaaS) con interfaz en tonos *slate*, sombras profundas flotantes, acentos blancos estructurales y tipografía actualizada.
  - **Oscura:** Modo bajo contraste para descanso visual o ambientes nocturnos. Anula fondos blancos de manera inteligente y adapta las tablas de datos para una excelente legibilidad. Al exportar PDF, este modo aplica una corrección dinámica temporal de un segundo hacia la "vista Normal", logrando que las impresiones en hojas blancas no salgan vacías.
  - **Siprosa Tucumán:** Paleta con identidad institucional basada en azules profundos, celestes de jerarquía y acentos en verde salud.

### 3.2 Mapeo de Columnas (LD y GC)
El sistema detecta automáticamente columnas en los archivos originales que sigan ciertos patrones de nomenclatura técnicos. Estas columnas son las que el usuario puede clasificar:
- **Prefijos Detectados:** El buscador de configuración rastrea encabezados que comiencen con: `LIB_0`, `GC_0`, `LIB_D`, `LIB_N`, `LIB_SC`, `LIB_COB`, `LIB_B`.
- **Libres Disponibilidad (LD):** El usuario selecciona qué columnas de este universo corresponden a incentivos o disponibilidades libres.
- **Guardias Críticas (GC):** El usuario selecciona las columnas restantes para conformar el reporte de Guardias Críticas. 
  - *Nota:* Una columna no puede pertenecer a ambos grupos simultáneamente.

### 3.3 Campos Estándar Predefinidos
Independientemente de la configuración de LD o GC, el sistema siempre proyecta y valida un conjunto de 33 campos base (Campos de Liquidación Completa). Entre los más importantes:
- **Identificación:** `NRO_DOCUMENTO`, `DESCAGENTE`, `CUIT_CUIL`.
- **Laborales:** `PLANTA`, `ORGANISMO`, `NIVEL`, `NUMERO_CARGO`, `FUNCION`.
- **Financieros:** `TOT_HAB`, `LIQUIDO`, `COSTO_LABORAL_02`, `SUELDO_MANO`.
- **Períodos:** `PERIODO_IMPUTADO`, `PERIODO_LIQUIDADO`.

### 3.4 Impacto de la Configuración en Reportes
La configuración guardada se almacena en los archivos `LD_config.csv` y `GC_config.csv` dentro de la carpeta `configuracion_parametros/`. Su impacto es:
1. **Reportes Específicos:** Los submenús "LD Liquidación" y "GC Liquidación" solo filtran registros que tengan valores distintos de cero en las columnas mapeadas.
2. **Generación de Auxiliares de Libre Disponibilidad:** A partir de las columnas configuradas en `LD_config.csv`, el sistema genera automáticamente:
   - `AuxLDLiquidacion.csv`: Filtra y proyecta las filas de liquidación que poseen valores en los conceptos de LD mapeados.
   - `AuxLDLiquidacionCodigos.csv`: Desglosa cada concepto contable de LD con importe (`003_`, `031`, `032`, `033`) en registros individuales por código. En este paso se deriva `Codigo_Optimo` extrayendo los últimos 6 caracteres formateados de la columna (ej. `003-34`, `032-95`), se aplican las sumas consolidadas en excepciones (`LIB_003_34` + `LIB_032_34` y `LIB_031_34` + `LIB_033_34`), se asigna `Codigo_para_clave` a partir de `LD_config_Conv_Codigo.csv` y se arma la `clave` determinística para auditoría.
3. **Cálculo de Control GC:** La columna `SUMA_GC` de la tabla auxiliar `AuxGCLiquidacion.csv` se calcula sumando únicamente las columnas mapeadas como GC.
4. **Dashboards:** Los gráficos de sectores (Tortas/Donuts) de LD y GC en el Informe de Liquidación se alimentan directamente de estos mapeos.
5. **Resumen de Gestión:** Las hojas de cálculo de áreas inyectan estos montos si están configurados.

### 3.5 Configuración de Códigos Guardias Críticas Importes
- **Función:** Gestiona los códigos arancelarios y sus montos aplicables a los distintos niveles y tipos de Guardias Críticas.
- **Control de Vigencia:** Cada código arancelario incluye dos campos de fecha (`ACTIVO_DESDE` y `ACTIVO_HASTA`) para llevar un control estricto de su período de validez.
  - Al agregar un nuevo registro, el sistema inicializa automáticamente la fecha de inicio (`ACTIVO_DESDE`) en **01/07/2026**.
  - Si el campo de fin de vigencia (`ACTIVO_HASTA`) se deja en blanco, el registro se considera activo indefinidamente a partir de su fecha de inicio.
- **Filtro de Fecha Activa:** La interfaz provee un calendario en la parte superior de la tabla que permite simular la visión de los códigos activos a una fecha específica. Al seleccionar una fecha, la tabla oculta automáticamente aquellos códigos cuya vigencia ya haya expirado o que aún no hayan entrado en vigor para el momento consultado.
- **Acciones y Controles de Interfaz:** Los registros previamente guardados se muestran bloqueados (solo lectura) para evitar modificaciones accidentales. En la columna de acciones se dispone de:
  - **Editar:** Desbloquea los campos del registro (a excepción de sus fechas de vigencia) para permitir cambios o correcciones en el monto o en la clave.
  - **Renovar / Actualizar:** Clona el registro existente creando uno nuevo inmediatamente debajo. Deja los datos preparados y posiciona el cursor en la fecha de inicio para que el usuario simplemente defina cuándo entra en vigencia el nuevo importe.
  - **Eliminar:** Borra el registro de la configuración.
- **Automatización y Reglas de Guardado:** Al guardar los códigos, el sistema aplica automáticamente las siguientes reglas de negocio:
  - **Validación de Duplicados:** Se bloquea el guardado si existen dos registros exactamente iguales en todos sus campos y fechas, mostrando una alerta al usuario.
  - **Cierre Automático de Vigencias:** Agrupa los registros por su clave única y, al detectar un registro más nuevo, asigna automáticamente al registro anterior una fecha de fin (`ACTIVO_HASTA`) de un día previo al inicio del nuevo.
  - **Ordenamiento Autónomo:** El archivo se auto-ordena dando prioridad a los registros más recientes (orden descendente por `ACTIVO_DESDE`) y, secundariamente, en orden ascendente por `CODIGO`.
- **Archivo de Persistencia:** Los datos y sus vigencias se guardan y mantienen ordenados en el archivo `GC_config_codigos_importes.csv` de la carpeta `configuracion_parametros/`.
  - **Preservación de Caracteres (UTF-8 con BOM):** El archivo se procesa de forma nativa utilizando la codificación UTF-8 e insertando una marca BOM (`\uFEFF`) al comienzo. Esto garantiza la integridad absoluta de las tildes y caracteres especiales (por ejemplo, en términos como "CIRUGÍA" o "MÉDICOS") tanto en el sistema como en la generación de la `CLAVEUNICA`, evitando cualquier tipo de corrupción visual si el archivo es abierto mediante herramientas externas (como Excel).

### 3.6 Configuración de Asignaciones (Base A3)
- **Función:** Permite la gestión (Alta, Baja, Modificación) de los datos de base de Asignaciones Familiares correspondientes al Área 3, desde una tabla interactiva en la interfaz.
- **Archivo de Persistencia:** Toda modificación realizada a través de la interfaz visual se guarda directamente en el archivo `Asig_A3_config_agentes_base.csv` ubicado en la carpeta `configuracion_parametros/`.
- **Columnas Administrables:**
  - `DESCAGENTE`: Nombre y apellido del agente.
  - `NRO_DOCUMENTO`: Número de documento identificatorio.
  - `ASIG_FAM`: Monto de la asignación familiar.
  - `PLANTA`: Categoría o régimen de contratación (Ej. Reemplazante no permanente).
  - `ORGANISMO`: Efector o entidad de prestación de servicio.

*Nota:* Los paneles de configuración que son independientes del archivo de liquidaciones unificadas (como Paletas de Colores, Efectores, Códigos Normatizados, Códigos de Guardias Críticas, SDYF y Asignaciones A3) cargan y son totalmente editables incluso si no se ha realizado ninguna conversión o importación de archivos de liquidación en el sistema.

### 3.7 Configuración de LD Efectores
- **Función:** Permite la gestión (Alta, Baja, Modificación) del catálogo de efectores y servicios de Libre Disponibilidad, mapeando cada combinación de efector y servicio origen hacia su correspondiente efector destino normalizado (`NUEVO EFECTOR`).
- **Archivo de Persistencia:** Los datos se almacenan en el archivo `LD_config_efectores.csv` dentro de la carpeta `configuracion_parametros/`, utilizando delimitador de punto y coma (`;`).
  - **Preservación de Caracteres (UTF-8 con BOM):** Al igual que en la configuración de Códigos de Guardias Críticas, este archivo se procesa en codificación UTF-8 e incluye la marca de orden de bytes (`\uFEFF`) al inicio. Esto asegura la total preservación e integridad de caracteres especiales, tildes y eñes (por ejemplo, en palabras como "MÉDICO", "SECCIÓN", "Dirección de Enfermería", "Direc. Epidemiología" o "Auditoría"), evitando corrupciones o caracteres de reemplazo tanto en la web como al abrir o editar la planilla en Excel.
- **Herramientas de la Interfaz:**
  - **Buscador en tiempo real:** Permite filtrar instantáneamente entre los más de 1.600 registros por cualquier coincidencia en efector, servicio o nuevo efector.
  - **Contador dinámico:** Muestra el número total de registros cargados y la cantidad de filas visibles coincidentes con la búsqueda.
  - **Renderizado de alto rendimiento:** Optimizado con `DocumentFragment` y asignación directa de propiedades DOM para una carga inmediata y fluida sin congelamientos de interfaz.

### 3.8 Configuración de LD Códigos Normatizados
- **Función:** Permite la gestión (Alta, Baja, Modificación) de la tabla de equivalencias de códigos normatizados para Libre Disponibilidad, mapeando cada código óptimo de origen (`Codigo Optimo`) hacia su código normalizado correspondiente utilizado para la clave de auditoría (`codigo_para_clave`).
- **Archivo de Persistencia:** Los datos se almacenan en el archivo `LD_config_Conv_Codigo.csv` dentro de la carpeta `configuracion_parametros/`, utilizando delimitador de punto y coma (`;`).
  - **Preservación de Caracteres (UTF-8 con BOM):** El archivo se procesa y persiste con codificación UTF-8 e incluye la marca de orden de bytes (`\uFEFF`) al inicio, garantizando máxima compatibilidad e integridad al visualizar o manipular la planilla tanto en la interfaz web como en programas externos como Microsoft Excel.
- **Herramientas y Diseño de la Interfaz:**
  - **Diseño Centrado y Compacto:** Para optimizar la ergonomía y legibilidad de esta tabla de códigos, el contenido del panel se presenta centralizado en pantalla con un ancho máximo del `35%` (`max-width: 35%`), adaptándose dinámicamente en pantallas más pequeñas.
  - **Buscador en tiempo real:** Dispone de un campo de búsqueda reactiva con botón de limpieza rápida (`X`) que filtra al instante por código óptimo o por código destino para clave.
  - **Contador dinámico:** Informa de manera inmediata la cantidad total de códigos configurados y la cantidad de filas visibles según el filtro aplicado.
  - **Acciones de Edición (ABM):** Permite agregar nuevos registros con el botón *"Agregar Fila"*, modificar los valores directamente en las celdas de entrada y eliminar registros individuales mediante el botón de papelera, recalculando el contador automáticamente en pantalla.
  - **Guardado y Notificación:** Al pulsar *"Guardar Códigos"*, el sistema persiste la tabla completa en el archivo CSV y notifica el resultado mediante un indicador de estado visual, disparando además el proceso de limpieza y regeneración de planillas auxiliares.

### 3.9 Regeneración Automática de Reportes Auxiliares
El sistema cuenta con un mecanismo de limpieza en segundo plano que garantiza la precisión de los datos auditados. Al modificar y guardar cualquier parámetro desde la pantalla de Configuración del Sistema (tales como Mapeo de LD/GC, Efectores LD o GC, Códigos e Importes, Fines de Semana y Feriados, o Asignaciones A3), el servidor ejecuta de forma silenciosa el borrado de las planillas auxiliares generadas previamente (`AuxGcNovedades.csv`, `AuxGCLiquidacion.csv`, `AuxResidentesLiquidacion.csv`, etc.). 
Esta acción asegura que, la próxima vez que el usuario consulte un reporte de control, el sistema no utilice archivos cacheados obsoletos, sino que recalcule y regenere estas planillas instantáneamente leyendo la configuración más reciente.

---

## 4. Control de Acceso y Sistema de Permisos
El sistema cuenta con un esquema de seguridad basado en roles y control de accesos para garantizar que cada tipo de usuario visualice y opere exclusivamente sobre las secciones y funciones autorizadas.

### 4.1 Pantalla de Acceso (Login)
Al ingresar a la plataforma, se presenta un panel de autenticación que requiere un nombre de usuario y contraseña válidos. Esta pantalla cuenta con un fondo interactivo y dinámico, adornado con partículas de colores que siguen de forma reactiva los movimientos del cursor del mouse, proporcionando una interfaz moderna y fluida de bienvenida.
- **Persistencia de Sesión:** La sesión activa del usuario se almacena en el almacenamiento de sesión (`sessionStorage`) y expira automáticamente al cerrar la pestaña o el navegador.
- **Cierre de Sesión (Logout):** El usuario puede cerrar su sesión de forma manual mediante el botón de cierre de sesión provisto en la tarjeta de perfil de la barra lateral, ubicado de manera elegante directamente debajo del nombre de usuario y su rol. Este botón premium de ancho completo incluye un icono descriptivo y texto de acción. Al hacer clic, limpia de forma segura todos los datos cargados en la sesión activa y retorna inmediatamente a la pantalla de acceso para evitar fugas de información.
- **Cierre de la Aplicación (Apagado del Servidor):** Cuando la aplicación se ejecuta en su versión instalable de escritorio o en su versión portable comprimida (.zip) para Windows, el usuario dispone del botón **"Cerrar Aplicación"** (representado con un icono de apagado rojo) en la barra lateral, ubicado debajo del botón de Cierre de Sesión. Al hacer clic y confirmar la acción, el sistema envía una solicitud de apagado seguro al backend, deteniendo inmediatamente el servidor de Node.js en segundo plano (`aud-server.exe`) y cerrando la ventana/pestaña activa de Google Chrome. Esto garantiza que no queden procesos de fondo huérfanos consumiendo recursos en la máquina del usuario.

### 4.2 Roles y Perfiles Preconfigurados
El sistema define tres roles principales basados en el perfil del usuario:
1. **Programador (Usuario: `progra`):** 
   - Es el rol de superadministrador técnico.
   - Posee privilegios globales (`all`) que le permiten visualizar todas las pantallas y realizar cualquier operación.
   - Tiene acceso exclusivo a la sección de **Gestión de Usuarios** para administrar los accesos del sistema.
   - Posee una protección especial: el usuario principal `progra` no puede ser eliminado ni se le pueden despojar sus permisos de administrador/programador.
2. **Administrador (Usuario: `Admin`):**
   - Diseñado para personal de auditoría e informes.
   - De forma predeterminada, accede a las pantallas de conversión (Inicio), Controles Manuales, Informe de Liquidación (Dashboard) y Configuración de Parámetros.
3. **Personal (Usuario: `Perso`):**
   - Orientado a operadores que necesitan un espectro completo de visualización y control sobre las liquidaciones y novedades mensuales.
   - Tiene acceso de manera predeterminada al Procesador de Lotes, Informe de Liquidación, Liquidación Completa (incluyendo Controles Auxiliares, Reemplazos, Residentes, Ley 100%, Asignaciones) y el módulo completo de visualización de Novedades.

### 4.3 Gestión de Usuarios (Exclusivo de Programador)
El usuario con rol de **Programador** dispone de una sección dedicada accesible desde el menú lateral. Las funciones habilitadas son:
- **Listar Usuarios:** Visualización consolidada de todas las cuentas creadas en el sistema, mostrando el nombre de usuario, su rol y un resumen simplificado de sus permisos de acceso.
- **Registrar Nuevo Usuario:** Formulario interactivo que permite añadir un nuevo usuario ingresando su nombre, contraseña, rol y seleccionando mediante casillas de verificación las pantallas específicas del sistema a las que tendrá autorización.
- **Editar Usuario Existente:** Permite modificar la contraseña, cambiar el rol asignado y reconfigurar en tiempo real las pantallas autorizadas.
- **Eliminar Usuario:** Permite remover definitivamente una cuenta de usuario del sistema (a excepción de la cuenta raíz `progra`).
- **Control Granular de Configuración:** Permite habilitar o deshabilitar de forma independiente cada uno de los 8 submenús (acordeones) de la sección de Configuración de Parámetros. Si el usuario cuenta con el permiso general de Configuración o es una cuenta antigua (sin sub-permisos definidos en su registro), dispondrá de acceso completo por defecto hasta que se restrinja selectivamente.
- **Persistencia de Datos:** Todos los usuarios, credenciales y permisos se guardan y persisten de manera estructurada en el archivo `usuarios.json` en la carpeta `configuracion_parametros/`.

### 4.4 Lógica de Permisos Dinámicos y Granularidad de Submenús
El sistema implementa un control de accesos granular a nivel de submenús. Cuando a un usuario se le asigna de manera específica uno o varios submenús dentro de categorías como **Novedades Mensuales**, **Liquidación Completa**, **Ley 100%**, **Asignaciones** o **Acumulado**, el sistema habilita de forma automática y transparente el acceso a la vista interna de grillas y reportes compartida (`liquidacion-completa-view`). 
Esta lógica garantiza que el usuario pueda interactuar al 100% con la información autorizada, cargar las tablas de datos y ejecutar los procesos correspondientes, sin requerir el permiso general del acordeón ni generar advertencias de acceso restringido en la consola.
De igual manera, al cerrar la sesión (`logout`), el sistema realiza una desconexión segura limpiando la vista mediante la desactivación de secciones activas, evitando forzar la carga de la pantalla de inicio si el usuario no tiene permisos para ella, previniendo advertencias de denegación de acceso en el navegador.

---

## 5. Agregado: Dependencia de Archivos y Origen de Datos en Vistas
Para el correcto funcionamiento de las pantallas y reportes de la aplicación, es necesario comprender el origen de los datos que consume cada vista:

### 5.1 Vistas y Reportes que dependen del archivo de Liquidación Unificada (`liquidaciones_unificadas.csv`)
Estas pantallas requieren que se haya subido y procesado al menos un lote de Liquidaciones en el Módulo de Inicio:
- **Inicio (Conversión)**: El panel de "Lotes de Liquidaciones Trabajados" lee el archivo de control `excel-convertidos.csv`.
- **Informe de Liquidación (Dashboard)**: Los gráficos analíticos y cálculos agregados de costo laboral se computan desde la liquidación consolidada.
- **Liquidación Completa (Padre)**: Carga y expone la grilla general con todos los registros.
- **Submenús de Liquidación Completa**:
  - **Únicos de Planta**: Realiza filtros por tipo de planta y días trabajados.
  - **Observar por Importes** y **Observar por Planta**: Ejecutan cruces y validaciones sobre los importes y áreas/planta de la liquidación.
  - **Reemplazos**, **LD Liquidación** y **GC Liquidación**: Consumen directamente la liquidación parametrizada.
  - **GC Para Control** y **GC Para Control Retro**: Agrupan los haberes de guardias críticas de la liquidación mensual y retroactiva.
  - **Residentes**: Filtra agentes de residencias del padrón unificado.
- **Ley 100% (Cálculo de ley 100%)**: Simula la proyección de jubilaciones a partir de los datos de la liquidación.
- **Asignaciones (Asignaciones Familiares y Asignaciones Familiares - Reemp)**: Filtra y expone los montos cobrados en las liquidaciones.
- **Acumulado (Topes de Ap. Jubilatorios)**: Lee e identifica agentes al límite de sus aportes en la liquidación.
- **Configuración de Parámetros -> Libres Disponibilidad (LD) y Guardias Críticas (GC)**: Estos dos paneles de mapeo extraen los encabezados del archivo unificado (`liquidaciones_unificadas.csv`). **Nota:** Si no se ha procesado ninguna liquidación en el sistema, ambos paneles mostrarán el mensaje *"No se encontraron columnas de configuración en el archivo unificado."* (este comportamiento es normal e independiente del resto de configuraciones).

### 5.2 Vistas y Reportes que dependen de los archivos de Novedades consolidados
Estas pantallas muestran datos provenientes del procesamiento de archivos Excel de novedades en el Módulo de Inicio:
- **Inicio (Conversión)**: El panel de "Lotes de Novedades Trabajadas" lee el archivo de control `excel-convertidos-novedades.csv`.
- **Resumen de Novedades Mensuales**: Carga el listado consolidado de lotes en la carpeta de novedades.
- **Novedades GC**: Consume el archivo unificado de novedades de guardias críticas (`gc.csv`).
- **Novedades GC Para Control**: Muestra el consolidado agrupado desde el archivo auxiliar de novedades (`AuxGcNovedades.csv`).
- **Novedades LD**: Consume y filtra interactivamente el archivo `ld.csv`.
- **Novedades LD Importes Por DNI**: Muestra los importes agrupados por DNI a partir de las novedades LD, consolidando los resultados sumarizados en el archivo `AuxLDNovedadesPorImporte.csv`.
- **Novedades Residentes**: Lee y expone los datos de `residentes.csv`.
- **Residentes - Criticidad**: Consume el archivo `criticidad.csv`.
- **Residentes - Fortalecimiento**: Consume el archivo `fortalecimiento.csv`.

### 5.3 Vistas y Reportes que dependen del Cruce de Ambos Orígenes (Liquidaciones y Novedades)
Estas vistas requieren la coexistencia de ambos tipos de archivos para su correcto análisis:
- **Control GC Liquidacion a Eps**: Cruza la liquidación mensual contra las novedades de guardias críticas.
- **Control GC No Liquidados**: Identifica novedades huérfanas sin contrapartida en la liquidación mensual.
- **LD Control de Liq a Efector**: Cruza `AuxLDLiquidacionCodigos.csv` contra `AuxLdNovedades.csv` mediante la clave única y el documento del agente para auditar conceptos liquidados y su envío por parte de los efectores.
- **Control Residentes de Liquidacion a Novedades**: Realiza cálculos y cruces entre los agentes de planta residentes y sus novedades correspondientes, permitiendo guardar observaciones en `AuxResidentesLiquidacion.csv`.

---

## 6. Documentación Técnica y Administración de Funciones (Desarrolladores)
El repositorio incluye una carpeta técnica dedicada (`Doc/`) y una herramienta de línea de comandos en Node.js (`scripts/doc-manager.js`) orientada a mantener actualizada la arquitectura del sistema y la especificación reconstruible de sus funciones.

### 6.1 Documentación Técnica Modular (`Doc/`)
- **`Doc/server.md`:** Documentación técnica integral del archivo `server.js`, cubriendo ficha técnica, objetivo, funcionalidad general, entradas y salidas, arquitectura completa del servidor Express (dependencias, `PORT = 3000`, resolución con `process.cwd()` para compatibilidad con `pkg`, inicialización automática de carpetas y `usuarios.json`, middlewares `static`/`json`/`urlencoded`/`multer`/`requireProgramador`, red local `127.0.0.1`, lectura en streaming, invalidación de caché auxiliar y apagado controlado `/api/shutdown`), tabla sincronizada de funciones internas y listado completo de los 61 endpoints HTTP con enlaces exactos a líneas del código fuente.
- **`Doc/funciones.md`:** Catálogo técnico detallado de las funciones de nivel superior del backend (iniciando por las 17 funciones de `server.js`). Cada ficha especifica identificación, rango de líneas, firma, tipo, objetivo enlazado a su referencia funcional en `MANUAL_USUARIO.md`, entradas, salidas, dependencias, algoritmo paso a paso para armado/reconstrucción, manejo de errores y ejemplo de uso.

### 6.2 Administrador Automático de Documentación (`scripts/doc-manager.js`)
Herramienta CLI sin dependencias externas ejecutable desde `package.json` que sincroniza el código fuente con `Doc/funciones.md` y mantiene estable la tabla de funciones en `Doc/server.md` sin sobrescribir las especificaciones redactadas:
- **`npm run doc:check`:** Audita que firmas, tipos, exportaciones, rangos de líneas y resúmenes en `Doc/funciones.md` y `Doc/server.md` coincidan con el código fuente.
- **`npm run doc:sync`:** Actualiza automáticamente los metadatos (`META`), el índice general de `Doc/funciones.md` y la tabla de resumen en `Doc/server.md`, agregando fichas borrador para funciones nuevas sin alterar la documentación existente.
- **`npm run doc:new`:** Crea una nueva ficha técnica en `Doc/funciones.md` (modo interactivo o por parámetros) antes de programar la función.
- **`npm run doc:scaffold -- <funcion>`:** Genera en consola (o con `--out <ruta>`) el esqueleto JavaScript de la función con bloque JSDoc, firma exacta y pasos lógicos comentados a partir de su especificación en `Doc/funciones.md`.
- **`npm run doc:spec -- <funcion>`:** Imprime en consola la ficha técnica completa de una función específica para consulta rápida o reconstrucción.




