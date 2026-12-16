#!/usr/bin/env node
/**
 * scripts/doc-manager.js
 *
 * Administrador técnico de documentación de funciones para `liquidaciones-etl`.
 * Sin dependencias externas (Node.js nativo: fs, path, readline).
 *
 * Comandos:
 *   node scripts/doc-manager.js check [--all]
 *   node scripts/doc-manager.js sync [--all]
 *   node scripts/doc-manager.js new [--file <archivo>] [--name <nombre>] [--type <sync|async|middleware>] [--params "<p1, p2>"] [--export]
 *   node scripts/doc-manager.js scaffold <id_o_nombre> [--out <archivo>]
 *   node scripts/doc-manager.js spec <id_o_nombre>
 */

'use strict';

const fs = require('fs');
const path = require('path');
const readline = require('readline');

const ROOT_DIR = process.cwd();
const DOC_DIR = path.join(ROOT_DIR, 'Doc');
const FUNCIONES_MD = path.join(DOC_DIR, 'funciones.md');

// Archivos activos por defecto (se inicia con server.js; ampliable progresivamente)
const DEFAULT_TARGET_FILES = ['server.js'];

// Catálogo completo del backend disponible con --all
const ALL_BACKEND_FILES = [
    'server.js',
    'etl_runner.js',
    'etl_novedades_runner.js',
    'services/conversor.js',
    'services/conversor_novedades.js',
    'services/limpiador.js',
    'services/limpiador_novedades.js',
    'services/unificador.js',
    'services/cargador.js'
];

const PLACEHOLDER_TAG = '*(Pendiente de documentar)*';

// ==========================================
// 1. UTILIDADES GENERALES
// ==========================================

function normalizeRelPath(filePath) {
    return filePath.replace(/\\/g, '/').replace(/^\.\//, '');
}

function getFuncId(relFile, funcName) {
    return `${normalizeRelPath(relFile)}::${funcName}`;
}

function toMarkdownAnchor(text) {
    return text
        .toLowerCase()
        .normalize('NFD')
        .replace(/[\u0300-\u036f]/g, '')
        .replace(/[^a-z0-9\s_-]/g, '')
        .trim()
        .replace(/\s+/g, '-');
}

function getDocFileForSource(relFile) {
    const baseName = path.basename(relFile, path.extname(relFile));
    return path.join(DOC_DIR, `${baseName}.md`);
}

function getTargetFiles(args) {
    if (args.includes('--all')) {
        return ALL_BACKEND_FILES.filter(f => fs.existsSync(path.join(ROOT_DIR, f)));
    }
    const fileFlagIdx = args.indexOf('--file');
    if (fileFlagIdx !== -1 && args[fileFlagIdx + 1]) {
        return [normalizeRelPath(args[fileFlagIdx + 1])];
    }
    return DEFAULT_TARGET_FILES.filter(f => fs.existsSync(path.join(ROOT_DIR, f)));
}

function escapeRegExp(str) {
    return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

// ==========================================
// 2. ANALIZADOR LÉXICO DE FUNCIONES JS
// ==========================================

/**
 * Escanea un archivo JS y devuelve un mapa con las profundidades de llaves
 * y las posiciones exactas (línea inicio / línea fin) de las funciones de nivel superior.
 */
function parseJsFunctions(relFile) {
    const absPath = path.join(ROOT_DIR, relFile);
    if (!fs.existsSync(absPath)) {
        return [];
    }

    const raw = fs.readFileSync(absPath, 'utf8');
    const source = raw.replace(/\r\n/g, '\n');
    const lines = source.split('\n');

    // 1. Detectar símbolos exportados en module.exports
    const exportedNames = detectExports(source);

    // 2. Escaneo léxico caracter a caracter para rastrear profundidad de llaves en código real
    const braceDepthAtLineStart = new Array(lines.length + 1).fill(0);
    const openBraceToCloseLine = new Map(); // offset -> { closeOffset, closeLine }
    const lineStartOffsets = [0];
    for (let i = 0; i < lines.length; i++) {
        lineStartOffsets.push(lineStartOffsets[i] + lines[i].length + 1);
    }

    function offsetToLine(offset) {
        let lo = 0;
        let hi = lines.length - 1;
        while (lo <= hi) {
            const mid = (lo + hi) >> 1;
            if (lineStartOffsets[mid] <= offset) {
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return lo; // 1-based
    }

    let state = 'code'; // code | line_comment | block_comment | single | double | template | regex
    let regexInClass = false;
    let braceDepth = 0;
    const braceStack = []; // { offset, isTemplateExpr }
    const templateBraceDepths = [];
    let currentLine = 1;
    let lastNonSpaceTokenChar = '';
    let lastIdentifier = '';

    const regexPredecessors = new Set([
        '', '(', '[', '{', ',', ';', ':', '=', '!', '&', '|', '?', '+', '-', '*', '%', '^', '~', '<', '>'
    ]);
    const regexKeywords = new Set(['return', 'case', 'throw', 'typeof', 'void', 'delete', 'in', 'instanceof', 'of', 'await', 'yield', 'else']);

    braceDepthAtLineStart[1] = 0;

    for (let i = 0; i < source.length; i++) {
        const ch = source[i];
        const next = source[i + 1] || '';

        if (ch === '\n') {
            currentLine++;
            if (state === 'line_comment') {
                state = 'code';
            }
            if (currentLine <= lines.length) {
                braceDepthAtLineStart[currentLine] = braceDepth;
            }
            continue;
        }

        if (state === 'line_comment') {
            continue;
        }

        if (state === 'block_comment') {
            if (ch === '*' && next === '/') {
                state = 'code';
                i++;
            }
            continue;
        }

        if (state === 'single') {
            if (ch === '\\') { i++; continue; }
            if (ch === "'") state = 'code';
            continue;
        }

        if (state === 'double') {
            if (ch === '\\') { i++; continue; }
            if (ch === '"') state = 'code';
            continue;
        }

        if (state === 'regex') {
            if (ch === '\\') { i++; continue; }
            if (ch === '[') { regexInClass = true; continue; }
            if (ch === ']') { regexInClass = false; continue; }
            if (ch === '/' && !regexInClass) {
                state = 'code';
                lastNonSpaceTokenChar = ')';
                lastIdentifier = '';
            }
            continue;
        }

        if (state === 'template') {
            if (ch === '\\') { i++; continue; }
            if (ch === '`') {
                state = 'code';
                lastNonSpaceTokenChar = ')';
                lastIdentifier = '';
                continue;
            }
            if (ch === '$' && next === '{') {
                braceDepth++;
                templateBraceDepths.push(braceDepth);
                braceStack.push({ offset: i + 1, isTemplateExpr: true });
                state = 'code';
                lastNonSpaceTokenChar = '{';
                lastIdentifier = '';
                i++;
            }
            continue;
        }

        // Estado: code
        if (ch === '/' && next === '/') {
            state = 'line_comment';
            i++;
            continue;
        }
        if (ch === '/' && next === '*') {
            state = 'block_comment';
            i++;
            continue;
        }
        if (ch === "'") {
            state = 'single';
            lastNonSpaceTokenChar = ')';
            lastIdentifier = '';
            continue;
        }
        if (ch === '"') {
            state = 'double';
            lastNonSpaceTokenChar = ')';
            lastIdentifier = '';
            continue;
        }
        if (ch === '`') {
            state = 'template';
            continue;
        }
        if (ch === '/') {
            if (regexPredecessors.has(lastNonSpaceTokenChar) || regexKeywords.has(lastIdentifier)) {
                state = 'regex';
                regexInClass = false;
                continue;
            }
        }

        if (ch === '{') {
            braceDepth++;
            braceStack.push({ offset: i, isTemplateExpr: false });
            lastNonSpaceTokenChar = '{';
            lastIdentifier = '';
            continue;
        }

        if (ch === '}') {
            const top = braceStack.pop();
            if (top) {
                openBraceToCloseLine.set(top.offset, {
                    closeOffset: i,
                    closeLine: currentLine
                });
                if (top.isTemplateExpr && templateBraceDepths[templateBraceDepths.length - 1] === braceDepth) {
                    templateBraceDepths.pop();
                    braceDepth = Math.max(0, braceDepth - 1);
                    state = 'template';
                    continue;
                }
            }
            braceDepth = Math.max(0, braceDepth - 1);
            lastNonSpaceTokenChar = '}';
            lastIdentifier = '';
            continue;
        }

        if (/[A-Za-z0-9_$]/.test(ch)) {
            if (/[A-Za-z0-9_$]/.test(source[i - 1] || '')) {
                lastIdentifier += ch;
            } else {
                lastIdentifier = ch;
            }
            lastNonSpaceTokenChar = ch;
        } else if (!/\s/.test(ch)) {
            lastNonSpaceTokenChar = ch;
            lastIdentifier = '';
        }
    }

    // 3. Identificar declaraciones de funciones de nivel superior (braceDepth === 0 al inicio de línea)
    const functions = [];

    for (let lineIdx = 0; lineIdx < lines.length; lineIdx++) {
        const lineNum = lineIdx + 1;
        if (braceDepthAtLineStart[lineNum] !== 0) continue;

        const trimmed = lines[lineIdx].trim();
        let match = null;
        let kind = null;
        let isAsync = false;
        let name = '';
        let params = '';

        // Patrón A: [async] function nombre(params) {
        match = trimmed.match(/^(async\s+)?function\s+([A-Za-z_$][\w$]*)\s*\(([^)]*)\)/);
        if (match) {
            isAsync = Boolean(match[1]);
            name = match[2];
            params = match[3].trim();
            kind = 'function';
        } else {
            // Patrón B: const|let|var nombre = [async] (params) => {
            match = trimmed.match(/^(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*(async\s+)?\(([^)]*)\)\s*=>\s*\{/);
            if (match) {
                isAsync = Boolean(match[2]);
                name = match[1];
                params = match[3].trim();
                kind = 'arrow';
            }
        }

        if (!name) continue;

        // Buscar la llave de apertura '{' de la función a partir del inicio de esta línea
        const searchStart = lineStartOffsets[lineIdx];
        let openBraceOffset = -1;
        for (let k = searchStart; k < source.length; k++) {
            if (source[k] === '{' && openBraceToCloseLine.has(k)) {
                openBraceOffset = k;
                break;
            }
        }

        const endLine = openBraceOffset !== -1
            ? openBraceToCloseLine.get(openBraceOffset).closeLine
            : lineNum;

        // Determinar tipo técnico (async | middleware | Promise | sync)
        const bodyText = lines.slice(lineIdx, endLine).join('\n');
        let funcType = 'sync';
        const paramList = params ? params.split(',').map(p => p.trim()).filter(Boolean) : [];
        if (
            paramList.length === 3 &&
            paramList[0] === 'req' &&
            paramList[1] === 'res' &&
            paramList[2] === 'next'
        ) {
            funcType = 'middleware';
        } else if (isAsync) {
            funcType = 'async';
        } else if (/return\s+new\s+Promise\s*\(/.test(bodyText)) {
            funcType = 'Promise';
        }

        const signature = kind === 'arrow'
            ? `const ${name} = ${isAsync ? 'async ' : ''}(${params}) =>`
            : `${isAsync ? 'async ' : ''}function ${name}(${params})`;

        functions.push({
            id: getFuncId(relFile, name),
            file: normalizeRelPath(relFile),
            name,
            params,
            paramList,
            type: funcType,
            signature,
            exported: exportedNames.has(name),
            startLine: lineNum,
            endLine
        });
    }

    return functions;
}

function detectExports(source) {
    const exported = new Set();

    // module.exports = { a, b: c, ... }
    const objExportRegex = /module\.exports\s*=\s*\{([\s\S]*?)\}/g;
    let m;
    while ((m = objExportRegex.exec(source)) !== null) {
        const inner = m[1];
        inner.split(',').forEach(part => {
            const clean = part.replace(/\/\/.*$/gm, '').replace(/\/\*[\s\S]*?\*\//g, '').trim();
            if (!clean) return;
            const colonParts = clean.split(':').map(s => s.trim());
            const sym = colonParts.length === 2 ? colonParts[1] : colonParts[0];
            if (/^[A-Za-z_$][\w$]*$/.test(sym)) {
                exported.add(sym);
            }
        });
    }

    // module.exports.foo = ... / exports.foo = ...
    const propExportRegex = /(?:module\.)?exports\.([A-Za-z_$][\w$]*)\s*=/g;
    while ((m = propExportRegex.exec(source)) !== null) {
        exported.add(m[1]);
    }

    return exported;
}

// ==========================================
// 3. LECTURA Y PARSEO DE Doc/funciones.md
// ==========================================

function parseFuncionesMd() {
    if (!fs.existsSync(FUNCIONES_MD)) {
        return { exists: false, entries: new Map(), order: [] };
    }

    const content = fs.readFileSync(FUNCIONES_MD, 'utf8').replace(/\r\n/g, '\n');
    const entries = new Map();
    const order = [];

    const blockRegex = /<!-- FUNC:START id="([^"]+)" -->\n([\s\S]*?)<!-- FUNC:END -->/g;
    let m;
    while ((m = blockRegex.exec(content)) !== null) {
        const id = m[1].trim();
        const block = m[2];
        const meta = parseMetaBlock(block);
        const body = extractBodyAfterMeta(block);
        const sections = parseSpecSections(body);

        entries.set(id, {
            id,
            meta,
            body,
            sections,
            rawBlock: m[0]
        });
        order.push(id);
    }

    return { exists: true, entries, order, rawContent: content };
}

function parseMetaBlock(block) {
    const metaMatch = block.match(/<!-- META:START -->\n([\s\S]*?)<!-- META:END -->/);
    const meta = {};
    if (!metaMatch) return meta;

    const lines = metaMatch[1].split('\n');
    for (const line of lines) {
        const rowMatch = line.match(/^\|\s*\*\*([^*]+)\*\*\s*\|\s*(.*?)\s*\|$/);
        if (rowMatch) {
            const key = rowMatch[1].trim();
            const val = rowMatch[2].trim();
            meta[key] = val;
        }
    }
    return meta;
}

function extractBodyAfterMeta(block) {
    const marker = '<!-- META:END -->';
    const idx = block.indexOf(marker);
    if (idx === -1) return block.trim();
    return block.slice(idx + marker.length).trim();
}

function parseSpecSections(body) {
    const sections = {};
    const regex = /^####\s+(.+)$/gm;
    const matches = [];
    let m;
    while ((m = regex.exec(body)) !== null) {
        matches.push({ title: m[1].trim(), index: m.index, contentStart: m.index + m[0].length });
    }
    for (let i = 0; i < matches.length; i++) {
        const start = matches[i].contentStart;
        const end = i + 1 < matches.length ? matches[i + 1].index : body.length;
        sections[matches[i].title] = body.slice(start, end).trim();
    }
    return sections;
}

function isBodyPending(body) {
    if (!body) return true;
    return body.includes(PLACEHOLDER_TAG);
}

function getFirstSentence(text) {
    if (!text) return '';
    // Tomar únicamente la primera línea útil (excluyendo líneas de Referencia funcional)
    const firstLine = text
        .replace(/<!--[\s\S]*?-->/g, '')
        .split('\n')
        .map(l => l.trim())
        .find(l => l && !l.startsWith('**Referencia funcional'));
    if (!firstLine || firstLine.includes(PLACEHOLDER_TAG)) return '';
    const cleaned = firstLine.replace(/\s+/g, ' ').trim();
    const dotIdx = cleaned.indexOf('. ');
    if (dotIdx !== -1) {
        return cleaned.slice(0, dotIdx + 1);
    }
    return cleaned;
}

// ==========================================
// 4. GENERACIÓN DE BLOQUES MARKDOWN
// ==========================================

function renderMetaTable({ id, file, startLine, endLine, type, signature, exported, status }) {
    const relLink = `../${file}`;
    const locCell = startLine && endLine
        ? `[\`L${startLine}-L${endLine}\`](${relLink}#L${startLine}-L${endLine})`
        : '`Sin implementar`';

    return [
        '<!-- META:START -->',
        '| Campo | Valor |',
        '| :--- | :--- |',
        `| **ID** | \`${id}\` |`,
        `| **Archivo** | [\`${file}\`](${relLink}) |`,
        `| **Ubicación** | ${locCell} |`,
        `| **Tipo** | \`${type}\` |`,
        `| **Firma** | \`${signature}\` |`,
        `| **Exportada** | ${exported ? 'Sí' : 'No'} |`,
        `| **Estado** | \`${status}\` |`,
        '<!-- META:END -->'
    ].join('\n');
}

function renderDefaultBody(fn) {
    const paramsText = fn.paramList && fn.paramList.length > 0
        ? fn.paramList.map(p => `  - \`${p}\`: ${PLACEHOLDER_TAG}`).join('\n')
        : '  - Ninguno.';

    return [
        '#### Objetivo',
        PLACEHOLDER_TAG,
        '',
        '#### Entradas',
        '- **Parámetros:**',
        paramsText,
        `- **Datos externos leídos:** ${PLACEHOLDER_TAG}`,
        '',
        '#### Salidas',
        `- **Valor de retorno:** ${PLACEHOLDER_TAG}`,
        `- **Efectos secundarios:** ${PLACEHOLDER_TAG}`,
        '',
        '#### Dependencias',
        `- **Constantes / Globales:** ${PLACEHOLDER_TAG}`,
        `- **Archivos (E/S):** ${PLACEHOLDER_TAG}`,
        `- **Funciones / Módulos invocados:** ${PLACEHOLDER_TAG}`,
        '',
        '#### Lógica Paso a Paso (Especificación de Armado)',
        `1. ${PLACEHOLDER_TAG}`,
        '',
        '#### Manejo de Errores y Casos Borde',
        `- ${PLACEHOLDER_TAG}`,
        '',
        '#### Ejemplo de Uso',
        '```js',
        `// ${fn.name}(${fn.params || ''})`,
        '```'
    ].join('\n');
}

function renderFunctionBlock(metaInfo, body) {
    return [
        `<!-- FUNC:START id="${metaInfo.id}" -->`,
        `### \`${metaInfo.name}\``,
        '',
        renderMetaTable(metaInfo),
        '',
        body.trim(),
        '<!-- FUNC:END -->'
    ].join('\n');
}

function renderIndexTable(allMetaList) {
    const header = [
        '<!-- INDEX:START -->',
        '| Función | Archivo | Líneas | Tipo | Exportada | Estado |',
        '| :--- | :--- | :--- | :--- | :--- | :--- |'
    ];

    const rows = allMetaList.map(item => {
        const anchor = toMarkdownAnchor(item.name);
        const relLink = `../${item.file}`;
        const loc = item.startLine && item.endLine
            ? `[\`L${item.startLine}-L${item.endLine}\`](${relLink}#L${item.startLine}-L${item.endLine})`
            : '`Sin implementar`';
        return `| [\`${item.name}\`](#${anchor}) | [\`${item.file}\`](${relLink}) | ${loc} | \`${item.type}\` | ${item.exported ? 'Sí' : 'No'} | \`${item.status}\` |`;
    });

    return [...header, ...rows, '<!-- INDEX:END -->'].join('\n');
}

function renderFullFuncionesDocument(allItems) {
    const grouped = new Map();
    for (const item of allItems) {
        if (!grouped.has(item.meta.file)) grouped.set(item.meta.file, []);
        grouped.get(item.meta.file).push(item);
    }

    const indexMd = renderIndexTable(allItems.map(i => i.meta));
    const sectionsMd = [];

    for (const [file, items] of grouped.entries()) {
        const docBasename = `${path.basename(file, path.extname(file))}.md`;
        const docExists = fs.existsSync(path.join(DOC_DIR, docBasename));
        const docLink = docExists ? ` — Ver arquitectura en [\`Doc/${docBasename}\`](${docBasename})` : '';
        sectionsMd.push(`## Funciones de \`${file}\`${docLink}\n`);
        for (const item of items) {
            sectionsMd.push(renderFunctionBlock(item.meta, item.body));
            sectionsMd.push('\n---\n');
        }
    }

    return [
        '# Catálogo Técnico de Funciones (`Doc/funciones.md`)',
        '',
        '> **Administrado por [`scripts/doc-manager.js`](../scripts/doc-manager.js)**  ',
        '> Este archivo concentra la especificación técnica completa de cada función del proyecto con el detalle necesario para **armarla o reconstruirla** directamente desde su ficha.  ',
        '> Los bloques `<!-- INDEX:START -->` y `<!-- META:START -->` se sincronizan automáticamente mediante `npm run doc:sync`; las secciones técnicas redactadas se preservan intactas.',
        '',
        '## Índice General',
        '',
        indexMd,
        '',
        '---',
        '',
        sectionsMd.join('\n').trim(),
        ''
    ].join('\n');
}

// ==========================================
// 5. SINCRONIZACIÓN CON Doc/<archivo>.md (ej. Doc/server.md)
// ==========================================

function parseExistingSummaryDescriptions(docContent, relFile) {
    const map = new Map();
    const blockRegex = new RegExp(
        `<!-- DOC_MANAGER:FUNCS_START file="${escapeRegExp(relFile)}" -->([\\s\\S]*?)<!-- DOC_MANAGER:FUNCS_END -->`
    );
    const match = docContent.match(blockRegex);
    if (!match) return map;

    const lines = match[1].split('\n');
    for (const line of lines) {
        // | `nombre()` | `tipo` | [L..-L..] | [Ficha](...) | Descripcion |
        // o formato anterior: | `nombre(...)` | `tipo` | [L..-L..] | Descripcion |
        const cols = line.split('|').map(c => c.trim()).filter((_, idx, arr) => idx > 0 && idx < arr.length - 1);
        if (cols.length >= 4 && cols[0].startsWith('`')) {
            const nameMatch = cols[0].match(/`([A-Za-z_$][\w$]*)/);
            if (nameMatch) {
                const desc = cols[cols.length - 1];
                if (desc && !desc.startsWith('---')) {
                    map.set(nameMatch[1], desc);
                }
            }
        }
    }
    return map;
}

function buildDocSummaryTable(relFile, codeFunctions, funcionesEntries, existingDescriptions) {
    const lines = [
        `<!-- DOC_MANAGER:FUNCS_START file="${relFile}" -->`,
        '| Función | Tipo | Líneas | Ficha técnica | Descripción breve |',
        '| :--- | :--- | :--- | :--- | :--- |'
    ];

    for (const fn of codeFunctions) {
        const entry = funcionesEntries.get(fn.id);
        const anchor = toMarkdownAnchor(fn.name);
        const objetivo = entry && entry.sections ? getFirstSentence(entry.sections['Objetivo']) : '';
        const prevDesc = existingDescriptions.get(fn.name) || '';
        const desc = objetivo || prevDesc || PLACEHOLDER_TAG;
        const relLink = `../${fn.file}`;
        const loc = `[\`L${fn.startLine}-L${fn.endLine}\`](${relLink}#L${fn.startLine}-L${fn.endLine})`;
        const fichaLink = `[Ver ficha](funciones.md#${anchor})`;
        lines.push(`| \`${fn.name}(${fn.params})\` | \`${fn.type}\` | ${loc} | ${fichaLink} | ${desc} |`);
    }

    lines.push('<!-- DOC_MANAGER:FUNCS_END -->');
    return lines.join('\n');
}

function syncFileDocSummary(relFile, codeFunctions, funcionesEntries, dryRun = false) {
    const docPath = getDocFileForSource(relFile);
    if (!fs.existsSync(docPath)) {
        return { docPath, found: false, changed: false };
    }

    const content = fs.readFileSync(docPath, 'utf8').replace(/\r\n/g, '\n');
    const markerRegex = new RegExp(
        `<!-- DOC_MANAGER:FUNCS_START file="${escapeRegExp(relFile)}" -->[\\s\\S]*?<!-- DOC_MANAGER:FUNCS_END -->`
    );

    if (!markerRegex.test(content)) {
        return { docPath, found: true, hasMarker: false, changed: false };
    }

    const existingDescriptions = parseExistingSummaryDescriptions(content, relFile);
    const newBlock = buildDocSummaryTable(relFile, codeFunctions, funcionesEntries, existingDescriptions);
    const updatedContent = content.replace(markerRegex, newBlock);
    const changed = updatedContent !== content;

    if (changed && !dryRun) {
        fs.writeFileSync(docPath, updatedContent, 'utf8');
    }

    return { docPath, found: true, hasMarker: true, changed };
}

// ==========================================
// 6. COMANDOS CLI
// ==========================================

function cmdSync(args) {
    if (!fs.existsSync(DOC_DIR)) fs.mkdirSync(DOC_DIR, { recursive: true });

    const targetFiles = getTargetFiles(args);
    const parsedDoc = parseFuncionesMd();

    // Escanear todas las funciones actuales en los archivos objetivo
    const codeById = new Map();
    const codeByFile = new Map();
    for (const relFile of targetFiles) {
        const funcs = parseJsFunctions(relFile);
        codeByFile.set(relFile, funcs);
        for (const fn of funcs) {
            codeById.set(fn.id, fn);
        }
    }

    const finalItems = [];
    const seenIds = new Set();
    let addedCount = 0;
    let updatedCount = 0;
    let orphanedCount = 0;

    // 1. Procesar funciones detectadas en el código fuente (en orden de archivo y línea)
    for (const relFile of targetFiles) {
        const funcs = codeByFile.get(relFile) || [];
        for (const fn of funcs) {
            seenIds.add(fn.id);
            const existing = parsedDoc.entries.get(fn.id);
            let body;
            if (existing) {
                body = existing.body;
                updatedCount++;
            } else {
                body = renderDefaultBody(fn);
                addedCount++;
            }
            const status = isBodyPending(body) ? 'Pendiente' : 'Documentada';
            finalItems.push({
                meta: {
                    id: fn.id,
                    name: fn.name,
                    file: fn.file,
                    startLine: fn.startLine,
                    endLine: fn.endLine,
                    type: fn.type,
                    signature: fn.signature,
                    exported: fn.exported,
                    status
                },
                body
            });
        }
    }

    // 2. Preservar fichas existentes que no están en los archivos escaneados (especificadas sin código, de otros archivos o huérfanas)
    for (const id of parsedDoc.order) {
        if (seenIds.has(id)) continue;
        const existing = parsedDoc.entries.get(id);
        const [filePart, namePart] = id.split('::');
        const prevStatus = (existing.meta['Estado'] || '').replace(/`/g, '').trim();
        const prevType = (existing.meta['Tipo'] || 'sync').replace(/`/g, '').trim();
        const prevSig = (existing.meta['Firma'] || `function ${namePart}()`).replace(/`/g, '').trim();
        const prevExported = (existing.meta['Exportada'] || 'No').trim() === 'Sí';
        const prevLoc = existing.meta['Ubicación'] || '';
        const locMatch = prevLoc.match(/L(\d+)-L(\d+)/);

        const belongsToScannedFile = targetFiles.includes(filePart);
        let status = prevStatus || 'Especificada (sin código)';
        let startLine = locMatch ? parseInt(locMatch[1], 10) : null;
        let endLine = locMatch ? parseInt(locMatch[2], 10) : null;

        if (belongsToScannedFile) {
            if (prevStatus === 'Especificada (sin código)') {
                status = 'Especificada (sin código)';
                startLine = null;
                endLine = null;
            } else {
                status = 'Huérfana';
                startLine = null;
                endLine = null;
                orphanedCount++;
            }
        }

        finalItems.push({
            meta: {
                id,
                name: namePart,
                file: filePart,
                startLine,
                endLine,
                type: prevType,
                signature: prevSig,
                exported: prevExported,
                status
            },
            body: existing.body
        });
    }

    const newMd = renderFullFuncionesDocument(finalItems);
    fs.writeFileSync(FUNCIONES_MD, newMd, 'utf8');

    // Re-parsear Doc/funciones.md actualizado para sincronizar Doc/<archivo>.md (ej. Doc/server.md)
    const updatedDoc = parseFuncionesMd();
    const syncedFileDocs = [];
    for (const relFile of targetFiles) {
        const funcs = codeByFile.get(relFile) || [];
        const res = syncFileDocSummary(relFile, funcs, updatedDoc.entries, false);
        if (res.found && res.hasMarker) {
            syncedFileDocs.push({ file: path.relative(ROOT_DIR, res.docPath), changed: res.changed });
        }
    }

    console.log(`[DOC-MANAGER] ✅ Sincronización completada en Doc/funciones.md`);
    console.log(`  - Archivos analizados: ${targetFiles.join(', ')}`);
    console.log(`  - Funciones sincronizadas: ${updatedCount} actualizadas, ${addedCount} agregadas, ${orphanedCount} huérfanas.`);
    for (const info of syncedFileDocs) {
        console.log(`  - Resumen en ${info.file}: ${info.changed ? 'actualizado' : 'sin cambios'}.`);
    }
}

function cmdCheck(args) {
    const targetFiles = getTargetFiles(args);
    const parsedDoc = parseFuncionesMd();
    const issues = [];

    if (!parsedDoc.exists) {
        console.error('[DOC-MANAGER] ❌ No existe Doc/funciones.md. Ejecutá: npm run doc:sync');
        process.exit(1);
    }

    const codeById = new Map();
    const codeByFile = new Map();
    for (const relFile of targetFiles) {
        const funcs = parseJsFunctions(relFile);
        codeByFile.set(relFile, funcs);
        for (const fn of funcs) {
            codeById.set(fn.id, fn);
        }
    }

    // 1. Verificar funciones en código vs Doc/funciones.md
    for (const [id, fn] of codeById.entries()) {
        const entry = parsedDoc.entries.get(id);
        if (!entry) {
            issues.push(`Falta documentar en Doc/funciones.md: ${id} (L${fn.startLine}-L${fn.endLine})`);
            continue;
        }
        const expectedLoc = `L${fn.startLine}-L${fn.endLine}`;
        if (!(entry.meta['Ubicación'] || '').includes(expectedLoc)) {
            issues.push(`Líneas desactualizadas en ${id}: doc tiene ${entry.meta['Ubicación'] || 'N/A'}, código tiene ${expectedLoc}`);
        }
        const docSig = (entry.meta['Firma'] || '').replace(/`/g, '').trim();
        if (docSig !== fn.signature) {
            issues.push(`Firma desactualizada en ${id}: doc tiene "${docSig}", código tiene "${fn.signature}"`);
        }
        const docType = (entry.meta['Tipo'] || '').replace(/`/g, '').trim();
        if (docType !== fn.type) {
            issues.push(`Tipo desactualizado en ${id}: doc tiene "${docType}", código tiene "${fn.type}"`);
        }
        const docExp = (entry.meta['Exportada'] || '').trim() === 'Sí';
        if (docExp !== fn.exported) {
            issues.push(`Estado de exportación desactualizado en ${id}: doc=${docExp ? 'Sí' : 'No'}, código=${fn.exported ? 'Sí' : 'No'}`);
        }
    }

    // 2. Verificar funciones en Doc/funciones.md ausentes en código
    const specOnly = [];
    for (const id of parsedDoc.order) {
        const [filePart] = id.split('::');
        if (!targetFiles.includes(filePart)) continue;
        if (!codeById.has(id)) {
            const entry = parsedDoc.entries.get(id);
            const status = (entry.meta['Estado'] || '').replace(/`/g, '').trim();
            if (status === 'Especificada (sin código)') {
                specOnly.push(id);
            } else {
                issues.push(`Función en Doc/funciones.md no encontrada en código: ${id}`);
            }
        }
    }

    // 3. Verificar sincronización del resumen en Doc/<archivo>.md (ej. Doc/server.md)
    for (const relFile of targetFiles) {
        const funcs = codeByFile.get(relFile) || [];
        const res = syncFileDocSummary(relFile, funcs, parsedDoc.entries, true);
        if (res.found && res.hasMarker && res.changed) {
            issues.push(`El bloque de resumen de funciones en ${path.relative(ROOT_DIR, res.docPath)} está desactualizado.`);
        }
    }

    if (specOnly.length > 0) {
        console.log(`[DOC-MANAGER] ℹ️ Fichas especificadas pendientes de implementación (${specOnly.length}):`);
        specOnly.forEach(id => console.log(`  - ${id}`));
    }

    if (issues.length === 0) {
        console.log(`[DOC-MANAGER] ✅ Documentación sincronizada (${codeById.size} funciones verificadas en ${targetFiles.join(', ')}).`);
        process.exit(0);
    } else {
        console.error(`[DOC-MANAGER] ⚠️ Se encontraron ${issues.length} desvíos:`);
        issues.forEach(msg => console.error(`  - ${msg}`));
        console.error('  Ejecutá "npm run doc:sync" para sincronizar automáticamente metadatos y resúmenes.');
        process.exit(1);
    }
}

function getFlagValue(args, flag) {
    const idx = args.indexOf(flag);
    if (idx === -1 || idx + 1 >= args.length) return null;
    return args[idx + 1];
}

async function askPrompt(rl, question, defaultVal = '') {
    const suffix = defaultVal ? ` [${defaultVal}]` : '';
    return new Promise(resolve => {
        rl.question(`${question}${suffix}: `, answer => {
            const trimmed = answer.trim();
            resolve(trimmed || defaultVal);
        });
    });
}

async function cmdNew(args) {
    let relFile = getFlagValue(args, '--file');
    let name = getFlagValue(args, '--name');
    let type = getFlagValue(args, '--type');
    let params = getFlagValue(args, '--params');
    let exported = args.includes('--export');

    const isInteractive = !relFile || !name;
    if (isInteractive) {
        const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
        try {
            relFile = relFile || await askPrompt(rl, 'Archivo destino (ej. server.js)', 'server.js');
            name = name || await askPrompt(rl, 'Nombre de la función (camelCase)', '');
            type = type || await askPrompt(rl, 'Tipo (sync / async / middleware / Promise)', 'async');
            params = params !== null ? params : await askPrompt(rl, 'Parámetros separados por coma (vacío si ninguno)', '');
            if (!exported) {
                const expAns = await askPrompt(rl, '¿Exportada en module.exports? (s/n)', 'n');
                exported = expAns.toLowerCase() === 's' || expAns.toLowerCase() === 'si';
            }
        } finally {
            rl.close();
        }
    }

    relFile = normalizeRelPath(relFile || 'server.js');
    name = (name || '').trim();
    type = (type || 'sync').trim();
    params = (params || '').trim();

    if (!name || !/^[A-Za-z_$][\w$]*$/.test(name)) {
        console.error('[DOC-MANAGER] ❌ Nombre de función inválido.');
        process.exit(1);
    }

    const id = getFuncId(relFile, name);
    const parsedDoc = parseFuncionesMd();
    if (parsedDoc.entries.has(id)) {
        console.error(`[DOC-MANAGER] ❌ Ya existe una ficha con ID "${id}" en Doc/funciones.md.`);
        process.exit(1);
    }

    const isAsync = type === 'async';
    const signature = `${isAsync ? 'async ' : ''}function ${name}(${params})`;
    const paramList = params ? params.split(',').map(p => p.trim()).filter(Boolean) : [];

    const newMeta = {
        id,
        name,
        file: relFile,
        startLine: null,
        endLine: null,
        type,
        signature,
        exported,
        status: 'Especificada (sin código)'
    };
    const newBody = renderDefaultBody({ name, params, paramList });

    // Reconstruir Doc/funciones.md preservando las entradas existentes
    const items = [];
    for (const existingId of parsedDoc.order) {
        const ex = parsedDoc.entries.get(existingId);
        const [fPart, nPart] = existingId.split('::');
        const locMatch = (ex.meta['Ubicación'] || '').match(/L(\d+)-L(\d+)/);
        items.push({
            meta: {
                id: existingId,
                name: nPart,
                file: fPart,
                startLine: locMatch ? parseInt(locMatch[1], 10) : null,
                endLine: locMatch ? parseInt(locMatch[2], 10) : null,
                type: (ex.meta['Tipo'] || 'sync').replace(/`/g, '').trim(),
                signature: (ex.meta['Firma'] || `function ${nPart}()`).replace(/`/g, '').trim(),
                exported: (ex.meta['Exportada'] || 'No').trim() === 'Sí',
                status: (ex.meta['Estado'] || 'Pendiente').replace(/`/g, '').trim()
            },
            body: ex.body
        });
    }

    items.push({ meta: newMeta, body: newBody });
    if (!fs.existsSync(DOC_DIR)) fs.mkdirSync(DOC_DIR, { recursive: true });
    fs.writeFileSync(FUNCIONES_MD, renderFullFuncionesDocument(items), 'utf8');

    console.log(`[DOC-MANAGER] ✅ Ficha creada en Doc/funciones.md: ${id}`);
    console.log(`  Completá la especificación en Doc/funciones.md y luego generá el esqueleto con:`);
    console.log(`  npm run doc:scaffold -- "${id}"`);
}

function findEntryByQuery(parsedDoc, query) {
    if (!query) return null;
    if (parsedDoc.entries.has(query)) {
        return parsedDoc.entries.get(query);
    }
    const matches = [];
    for (const [id, entry] of parsedDoc.entries.entries()) {
        const [, name] = id.split('::');
        if (name.toLowerCase() === query.toLowerCase()) {
            matches.push(entry);
        }
    }
    if (matches.length === 1) return matches[0];
    if (matches.length > 1) {
        console.error(`[DOC-MANAGER] ⚠️ Hay varias funciones llamadas "${query}". Especificá el ID completo:`);
        matches.forEach(m => console.error(`  - ${m.id}`));
        process.exit(1);
    }
    return null;
}

function cmdSpec(args) {
    const query = args[0];
    if (!query) {
        console.error('Uso: node scripts/doc-manager.js spec <archivo::funcion | nombreFuncion>');
        process.exit(1);
    }
    const parsedDoc = parseFuncionesMd();
    const entry = findEntryByQuery(parsedDoc, query);
    if (!entry) {
        console.error(`[DOC-MANAGER] ❌ No se encontró la función "${query}" en Doc/funciones.md.`);
        process.exit(1);
    }
    console.log(entry.rawBlock);
}

function cmdScaffold(args) {
    const query = args[0];
    if (!query) {
        console.error('Uso: node scripts/doc-manager.js scaffold <archivo::funcion | nombreFuncion> [--out <ruta>]');
        process.exit(1);
    }

    const parsedDoc = parseFuncionesMd();
    const entry = findEntryByQuery(parsedDoc, query);
    if (!entry) {
        console.error(`[DOC-MANAGER] ❌ No se encontró la función "${query}" en Doc/funciones.md.`);
        process.exit(1);
    }

    const signature = (entry.meta['Firma'] || '').replace(/`/g, '').trim();
    const type = (entry.meta['Tipo'] || 'sync').replace(/`/g, '').trim();
    const file = (entry.meta['Archivo'] || '').match(/`([^`]+)`/)?.[1] || 'server.js';
    const sections = entry.sections || {};

    const objetivo = (sections['Objetivo'] || '').trim();
    const entradas = (sections['Entradas'] || '').trim();
    const salidas = (sections['Salidas'] || '').trim();
    const logica = (sections['Lógica Paso a Paso (Especificación de Armado)'] || '').trim();

    // Extraer parámetros de la firma
    const paramsMatch = signature.match(/\(([^)]*)\)/);
    const paramNames = paramsMatch && paramsMatch[1].trim()
        ? paramsMatch[1].split(',').map(p => p.trim()).filter(Boolean)
        : [];

    // Extraer pasos numerados de la sección de lógica
    const logicSteps = logica
        .split('\n')
        .map(l => l.trim())
        .filter(l => /^\d+\.\s+/.test(l));

    const jsdocLines = ['/**'];
    if (objetivo) {
        objetivo.split('\n').forEach(l => jsdocLines.push(` * ${l.trim()}`));
    }
    jsdocLines.push(` * @source Doc/funciones.md (${entry.id})`);
    jsdocLines.push(` * @file ${file}`);
    for (const p of paramNames) {
        const paramDescMatch = entradas.match(new RegExp(`\`${escapeRegExp(p)}\`\\s*:\\s*(.+)`));
        const desc = paramDescMatch ? paramDescMatch[1].trim() : 'Parámetro de entrada';
        jsdocLines.push(` * @param {*} ${p} - ${desc}`);
    }
    const retMatch = salidas.match(/\*\*Valor de retorno:\*\*\s*(.+)/);
    jsdocLines.push(` * @returns {*} ${retMatch ? retMatch[1].trim() : 'Resultado de la operación'}`);
    jsdocLines.push(' */');

    const bodyComments = logicSteps.length > 0
        ? logicSteps.map(step => `        // ${step}`)
        : ['        // TODO: Implementar lógica según Doc/funciones.md'];

    let codeBlock;
    if (type === 'Promise') {
        codeBlock = [
            ...jsdocLines,
            `${signature} {`,
            '    return new Promise((resolve, reject) => {',
            '        try {',
            ...bodyComments.map(l => `    ${l}`),
            '            resolve();',
            '        } catch (error) {',
            '            reject(error);',
            '        }',
            '    });',
            '}'
        ].join('\n');
    } else if (type === 'middleware') {
        codeBlock = [
            ...jsdocLines,
            `${signature} {`,
            ...bodyComments.map(l => l.replace(/^    /, '')),
            '    return next();',
            '}'
        ].join('\n');
    } else {
        codeBlock = [
            ...jsdocLines,
            `${signature} {`,
            '    try {',
            ...bodyComments,
            '    } catch (error) {',
            `        console.error('[SERVER] ❌ Error en ${entry.id}:', error.message);`,
            '        throw error;',
            '    }',
            '}'
        ].join('\n');
    }

    const outPath = getFlagValue(args, '--out');
    if (outPath) {
        const resolved = path.resolve(ROOT_DIR, outPath);
        fs.writeFileSync(resolved, codeBlock + '\n', 'utf8');
        console.log(`[DOC-MANAGER] ✅ Esqueleto escrito en ${outPath}`);
    } else {
        console.log(codeBlock);
    }
}

function printHelp() {
    console.log(`
Administrador de Documentación de Funciones (liquidaciones-etl)
Uso:
  node scripts/doc-manager.js check [--all] [--file <ruta>]
      Audita el código contra Doc/funciones.md y los resúmenes en Doc/<archivo>.md.

  node scripts/doc-manager.js sync [--all] [--file <ruta>]
      Sincroniza metadatos (líneas, firma, tipo, exportación), agrega fichas nuevas
      sin sobrescribir especificaciones redactadas y actualiza Doc/server.md.

  node scripts/doc-manager.js new [--file <archivo>] [--name <nombre>] [--type <tipo>] [--params "<p1, p2>"] [--export]
      Da de alta una nueva ficha técnica en Doc/funciones.md (modo spec-first).

  node scripts/doc-manager.js scaffold <id_o_nombre> [--out <ruta>]
      Genera en consola (o archivo destino) el esqueleto JS + JSDoc + pasos lógicos
      a partir de su ficha en Doc/funciones.md.

  node scripts/doc-manager.js spec <id_o_nombre>
      Muestra en consola la ficha técnica completa de una función.
`);
}

// ==========================================
// 7. PUNTO DE ENTRADA
// ==========================================

async function main() {
    const [, , command, ...args] = process.argv;
    switch (command) {
        case 'sync':
            cmdSync(args);
            break;
        case 'check':
            cmdCheck(args);
            break;
        case 'new':
            await cmdNew(args);
            break;
        case 'scaffold':
            cmdScaffold(args);
            break;
        case 'spec':
            cmdSpec(args);
            break;
        default:
            printHelp();
            break;
    }
}

main().catch(err => {
    console.error('[DOC-MANAGER] ❌ Error inesperado:', err.message);
    process.exit(1);
});
