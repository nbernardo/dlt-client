import { BaseController } from "../../../../@still/component/super/service/BaseController.js";
import { AppTemplate } from "../../../../config/app-template.js";
import { InputDropdown } from "../../../util/InputDropdownUtil.js";
import { WorkspaceService } from "../../../services/WorkspaceService.js";
import { GovernanceMainComponent } from "../GovernanceMainComponent.js";
import { CustomMappingFormController } from "./CustomMappingFormController.js";
import jsyaml from "https://cdn.jsdelivr.net/npm/js-yaml@4.1.0/dist/js-yaml.mjs";
import { XMLParser, XMLValidator } from "https://cdn.jsdelivr.net/npm/fast-xml-parser@5.11.2/+esm";
import { sapTemplate } from "../source-template/sap.js";
import { capTemplate } from "../source-template/cap.js";

export class CustomMappingController extends BaseController {

  /** @type { GovernanceMainComponent } */ obj;
  editor;
  /** Read-only Monaco showing the XML generated from the YAML */
  xmlEditor;
  selectedConnection = '';
  databaseSchema = {};
  tableNames = [];
  selectedTable = '';
  selectedField = '';

  /** Tables offered by the intellisense (empty = all tables of the connection) */
  allowedTables = new Set();
  /** One-to-many relationships: { parentTable, parentColumn, childTable, childColumn } ("one" = parent) */
  relationships = [];
  /** Relationship being built in the form */
  relDraft = { parentTable: '', parentColumn: '', childTable: '', childColumn: '' };
  tableFilter = '';
  /** Also select the parent key of every join, so each child row can be grouped under its parent */
  includeJoinKeys = true;

  /** Filter criteria: { table, column, operator, value, connector }; connector (AND/OR) joins it to the previous one */
  filters = [];
  filterDraft = { table: '', column: '', operator: '=', value: '', connector: 'AND' };
  /** Incremental loading: rows whose field is not newer than the last run are skipped ({ table: '', column: '' } = off) */
  incremental = { table: '', column: '' };
  /** Query parameter that receives the date/time of the last run (null/empty = no incremental filter) */
  incrementalParam = 'last_run_datetime';

  /** Visual (form) mode of the editor: another view over the same YAML */
  /** @type { CustomMappingFormController } */ formView;

  /** @type { InputDropdown } */ tableDropdown;
  /** @type { InputDropdown } */ fieldDropdown;
  /** @Prop */ dataQuery;

  /** Source XML (replace with the XML supplied for the template, or call loadXml(xml)) */
  xmlContent = `<?xml version="1.0" encoding="UTF-8"?>
<transacaoes>
  <transacao>
    <idTracao></idTracao>
    <operacao>
      <nomeCliente></nomeCliente>
      <conta></conta>
    </operacao>
  </transacao>
</transacaoes>
`;

  /** Derived from xmlContent in init() / loadXml() */
  yamlContent = '';

  /** @returns { HTMLElement } */ $ = (ref) => this.obj.container.querySelector(ref);
  /** @returns { HTMLElement } */ $$ = (ref) => this.obj.container.querySelectorAll(ref);

  async init(templateSource) {

    if(templateSource)
      this.xmlContent = templateSource === 'sap' ? sapTemplate : capTemplate;

    try { 
      this.yamlContent = this.xmlToYaml(this.xmlContent);
      if(templateSource) this.editor.setValue(this.yamlContent); 
    }
    catch (err) { AppTemplate.toast.error('Invalid source XML: ' + err.message); }

    this.initEditor();
    this.initXmlEditor();
    this.initCompletionProvider();
    this.initConfigPanels();
    this.formView ??= new CustomMappingFormController(this);
    this.formView.init();   // wires the YAML / Visual switch
    this.showSourceXml();   // right side starts as the original XML; it is regenerated as the YAML is edited

    const secretList = await WorkspaceService.listSecrets(1 /** 1 = DBSecrets */);
    this.obj.sourceConnections = secretList;

    // Force Monaco layout refresh after the tab container is rendered/visible
    setTimeout(() => { this.editor?.layout(); this.xmlEditor?.layout(); }, 150);
  }

  initEditor() {
    // Accepts the new id, falls back to the old one if the HTML wasn't renamed
    const container = this.$('#custom-yaml-editor') || this.$('#custom-xml-editor');
    if (!container || this.editor) return;

    this.editor = monaco.editor.create(container, {
      value: this.yamlContent, language: 'yaml', theme: 'vs-light', automaticLayout: true, minimap: { enabled: false },
      scrollBeyondLastLine: false, fontSize: 13, tabSize: 2, insertSpaces: true, fixedOverflowWidgets: true,
      wordBasedSuggestions: 'off', quickSuggestions: { other: true, comments: false, strings: true }
    });

    this.editor.onDidChangeModelContent(() => {
      this.yamlContent = this.editor.getValue();
      clearTimeout(this._xmlTimer);
      this._xmlTimer = setTimeout(() => this.renderXmlPreview(), 250);   // live XML output
    });
  }

  /** Read-only editor on the right side that shows the generated XML */
  initXmlEditor() {
    const container = this.$('#custom-xml-output');
    if (!container || this.xmlEditor) return;

    this.xmlEditor = monaco.editor.create(container, {
      value: '',
      language: 'xml',
      theme: 'vs-light',
      readOnly: true,
      domReadOnly: true,
      automaticLayout: true,
      minimap: { enabled: false },
      scrollBeyondLastLine: false,
      fontSize: 13,
      wordWrap: 'on',
      renderLineHighlight: 'none',
      fixedOverflowWidgets: true
    });
  }

  /** Converts the current YAML and shows it in the XML editor.
   *  While the YAML is invalid (e.g. half-typed "{actor.") the last valid XML stays visible. */
  renderXmlPreview() {
    if (!this.xmlEditor) return;
    const status = this.$('#custom-xml-status');

    try {
      const xml = this.yamlToXml(this.editor ? this.editor.getValue() : this.yamlContent);

      if (this.xmlEditor.getValue() !== xml) {
        const scrollTop = this.xmlEditor.getScrollTop();
        this.xmlEditor.setValue(xml);              // programmatic updates work on a read-only editor
        this.xmlEditor.setScrollTop(scrollTop);    // don't jump to the top on every keystroke
      }
      if (status) { status.textContent = 'XML is in sync with the YAML'; status.style.color = '#2e7d32'; }
    } catch (err) {
      if (status) {
        status.textContent = 'Invalid YAML, showing last valid XML: ' + String(err?.message || err).split('\n')[0];
        status.style.color = '#b26a00';
      }
    }
  }

  normalizeColumns = (raw = []) =>
     raw.map(c => typeof c === 'string' ? c : (c.column_name || c.name || c.field || String(c)) );

  initCompletionProvider() {
    CustomMappingController._completionDisposable?.dispose();

    // Command executed by Monaco right after a field suggestion is accepted
    CustomMappingController._sqlCommandDisposable?.dispose();
    CustomMappingController._sqlCommandDisposable = monaco.editor.registerCommand('customMapping.logSql', () => this.logSqlQueries());

    CustomMappingController._completionDisposable = monaco.languages.registerCompletionItemProvider('yaml', {
        // '{' opens the table list, '.' opens the field list
        triggerCharacters: ['{', '.'],

        provideCompletionItems: (model, position) => {
          const empty = { suggestions: [] };

          if (!this.editor || model !== this.editor.getModel()) return empty;

          const content = model.getLineContent(position.lineNumber);
          const before = content.substring(0, position.column - 1), after = content.substring(position.column - 1);

          // Only in the VALUE of a property:  "key: ..." or "- key: ..."
          if (!/^\s*(?:-\s+)?[^\s:#'"][^#]*?:\s+/.test(before)) return empty;

          // Does a '}' already follow the cursor? (Monaco may auto-close brackets)
          const hasClosingBrace = after.startsWith('}');

          // Text typed after the last "{". Table names can contain dots (e.g. public.sale_order)
          const typedMatch = before.match(/\{([A-Za-z0-9_.-]*)$/);
          if (!typedMatch) return empty;

          const typed = typedMatch[1];
          const available = this.getAvailableTables();

          // 1) "{schema.table." or "{schema.table.partialField" -> fields (the longest matching table name wins)
          const tableKey = this.findTablePrefix(typed, available);
          if (tableKey) {
            const typedField = typed.slice(tableKey.length + 1);
            if (!/^[A-Za-z0-9_]*$/.test(typedField)) return empty;

            const range = {
              startLineNumber: position.lineNumber,
              endLineNumber: position.lineNumber,
              startColumn: position.column - typedField.length,
              endColumn: position.column
            };

            return {
              suggestions: this.normalizeColumns(this.databaseSchema[tableKey]).map(col => ({
                label: col,
                kind: monaco.languages.CompletionItemKind.Field,
                insertText: hasClosingBrace ? col : col + '}',
                command: { id: 'customMapping.logSql', title: 'Log SQL' },
                detail: `Column of '${tableKey}'`,
                range
              }))
            };
          }

          // 2) "{" or "{partial.table.name" -> tables (all of them when nothing is typed yet)
          const range = {
            startLineNumber: position.lineNumber,
            endLineNumber: position.lineNumber,
            startColumn: position.column - typed.length,
            endColumn: position.column
          };

          return {
            suggestions: available.map(tbl => ({
              label: tbl,
              kind: monaco.languages.CompletionItemKind.Class,
              insertText: tbl + '.',
              command: { id: 'editor.action.triggerSuggest', title: 'Suggest fields' },
              detail: 'Table from connection',
              range
            }))
          };
        }
      });
  }

  async onConnectionChange(connectionName) {
    this.selectedConnection = connectionName;
    this.resetConfig();
    if (!connectionName) {
      this.databaseSchema = {};
      this.tableNames = [];
      this.tableDropdown?.setDataSource([]);
      this.fieldDropdown?.setDataSource([]);
      this.renderConfigPanels();
      return;
    }

    try {
      const data = await WorkspaceService.getConnectionDetails(connectionName, true);
      this.databaseSchema = data.tables || {};
      this.tableNames = Object.keys(this.databaseSchema);
      if (this.tableDropdown) this.tableDropdown.setDataSource(this.tableNames);
      this.renderConfigPanels();
    } catch (err) {
      AppTemplate.toast.error("Error loading connection metadata: " + err.message);
    }
  }

  updateFieldOptions(tableName) {
    const columns = this.normalizeColumns(this.databaseSchema[tableName] || []);
    this.fieldDropdown?.setDataSource(columns);
  }

  async saveCustomMapping() {
    const yamlConfig = this.editor ? this.editor.getValue() : this.yamlContent;
    const xmlConfig = this.logXml(); // YAML converted to XML, null if the YAML is invalid

    if (!xmlConfig) return AppTemplate.toast.error('Fix the YAML errors before saving.');

    const payload = {
      type: 'xml', connectionName: this.selectedConnection, templateName: this.obj.templateMappingName.value,
      xmlConfig, yamlConfig, dataQuery: Object.values(this.buildSqlQueries())[0] || '',
      dataQueries: this.buildSqlQueries(), // one query per hierarchy (root table)
      allowedTables: [...this.allowedTables], relationships: this.relationships,
      filters: this.filters, // [{ table, column, operator, value, connector }]
      // the pipeline passes the date/time of its last run as this query parameter (null/empty = no filter)
      incremental: this.getActiveIncremental() ? { ...this.getActiveIncremental(), param: this.incrementalParam } : null,
      relationships: this.relationships
    };
    
    let result = await this.obj.serviceController.saveMappedTemplate(payload);
    result = await result.json()
    if(result.success) return AppTemplate.toast.success('Custom data mapping saved successfully');
    AppTemplate.toast.error(result.result.error)
  }

  /* ------------------ Available tables & relationships ------------------ */
  /** Tables offered by the intellisense: the selected ones (all of them while none is selected) */
  getAvailableTables() {
    return this.allowedTables.size
      ? this.tableNames.filter(t => this.allowedTables.has(t)) : this.tableNames;
  }

  /** Relationships whose two tables are both available */
  getActiveRelationships() {
    const avail = new Set(this.getAvailableTables());
    return this.relationships.filter(r => avail.has(r.parentTable) && avail.has(r.childTable));
  }

  /** Longest table name T such that text starts with "T." (case-insensitive), or null */
  findTablePrefix(text, tables) {
    const low = text.toLowerCase();
    return tables.filter(t => low.startsWith(t.toLowerCase() + '.')).sort((a, b) => b.length - a.length)[0] || null;
  }

  columnsOf = (table) =>  table ? this.normalizeColumns(this.databaseSchema[table] || []) : [];

  escapeHtml = (v) =>  String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

  emptyDraft = () => ({ parentTable: '', parentColumn: '', childTable: '', childColumn: '' });
  
  /** State only (no rendering): used when the connection changes */
  resetConfig() {
    this.allowedTables = new Set();
    this.relationships = [];
    this.relDraft = this.emptyDraft();
    this.tableFilter = '';
    this.filters = [];
    this.filterDraft = this.emptyFilterDraft();
    this.incremental = { table: '', column: '' };
  }

  /** Public: restore a saved selection. Call it after onConnectionChange() has finished for that connection. */
  loadConfig({ allowedTables = [], relationships = [], filters = [], incremental = null } = {}) {
    this.allowedTables = new Set(allowedTables.filter(t => this.tableNames.includes(t)));
    this.relationships = relationships.filter(r => this.databaseSchema[r.parentTable] && this.databaseSchema[r.childTable]);
    this.relDraft = this.emptyDraft();
    this.filters = filters.filter(f => this.databaseSchema[f.table]);
    this.filterDraft = this.emptyFilterDraft();
    this.incremental = incremental && this.databaseSchema[incremental.table]
      ? { table: incremental.table, column: incremental.column || '' } : { table: '', column: '' };
    this.renderConfigPanels();
  }

  /** Builds the (static) skeleton of both panels once and wires their events */
  initConfigPanels() {
    const picker = this.$('#custom-tables-picker');
    if (picker && !picker.dataset.ready) {
      picker.dataset.ready = '1';
      picker.innerHTML = `
        <input type="text" id="cm-table-filter" placeholder="Filter tables...">
        <div class="cm-actions">
          <button type="button" class="btn btn-sm" id="cm-tables-all">Select shown</button>
          <button type="button" class="btn btn-sm" id="cm-tables-none">Clear</button>
        </div>
        <div id="cm-table-list" class="cm-list"></div><div id="cm-table-hint" class="cm-hint"></div>`;

      picker.addEventListener('input', e => {
        if (e.target.id !== 'cm-table-filter') return;
        this.tableFilter = e.target.value;
        this.renderTableList();
      });
      picker.addEventListener('change', e => {
        const table = e.target.dataset?.table;
        if (table) this.toggleTable(table, e.target.checked);
      });
      picker.addEventListener('click', e => {
        if (e.target.closest('#cm-tables-all')) this.selectShownTables(true);
        else if (e.target.closest('#cm-tables-none')) this.selectShownTables(false);
      });
    }

    const rel = this.$('#custom-relationships');
    if (rel && !rel.dataset.ready) {
      rel.dataset.ready = '1';
      rel.innerHTML = `
        <div class="cm-rel-form">
          <span class="cm-side-label">One (parent)</span>
          <div class="cm-side"><select id="cm-rel-ptable"></select><select id="cm-rel-pcol"></select></div>
          <span class="cm-side-label">Many (child)</span>
          <div class="cm-side"><select id="cm-rel-ctable"></select><select id="cm-rel-ccol"></select></div>
          <button type="button" class="btn btn-primary btn-sm" id="cm-rel-add" style="width:auto;">Add relationship</button>
        </div>
        <div id="cm-rel-list" class="cm-rel-list"></div>`;

      rel.addEventListener('change', e => {
        const d = this.relDraft;
        switch (e.target.id) {
          case 'cm-rel-ptable': d.parentTable = e.target.value; d.parentColumn = ''; break;
          case 'cm-rel-pcol':   d.parentColumn = e.target.value; break;
          case 'cm-rel-ctable': d.childTable = e.target.value; d.childColumn = ''; break;
          case 'cm-rel-ccol':   d.childColumn = e.target.value; break;
          default: return;
        }
        this.renderRelationshipForm();
      });
      rel.addEventListener('click', e => {
        if (e.target.closest('#cm-rel-add')) return this.addRelationship();
        const rm = e.target.closest('[data-remove]');
        if (rm) this.removeRelationship(Number(rm.dataset.remove));
      });
    }

    this.initQueryOptionPanels();
    this.renderConfigPanels();
  }

  renderConfigPanels() {
    this.renderQueryOptionPanels();
    this.renderTableList();
    this.renderRelationshipForm();
    this.renderRelationshipList();
  }

  renderTableList() {
    const list = this.$('#cm-table-list');
    if (!list) return;

    const f = this.tableFilter.trim().toLowerCase();
    const visible = this.tableNames.filter(t => t.toLowerCase().includes(f));

    list.innerHTML = visible.length
      ? visible.map(t => `<label class="cm-item"><input type="checkbox" data-table="${this.escapeHtml(t)}"${this.allowedTables.has(t) ? ' checked' : ''}> <span>${this.escapeHtml(t)}</span></label>`).join('')
      : `<span class="text-muted" style="font-size:11px;">${this.tableNames.length ? 'No table matches the filter' : 'Select a connection to load its tables'}</span>`;

    const hint = this.$('#cm-table-hint');
    if (hint) {
      const n = this.allowedTables.size;
      hint.textContent = n
        ? `${n} table(s) available in the intellisense` : (this.tableNames.length ? 'No table selected: all tables are available' : '');
    }
  }

  toggleTable(table, on) {
    on ? this.allowedTables.add(table) : this.allowedTables.delete(table);
    this.onTablesChanged();
  }

  selectShownTables(on) {
    const f = this.tableFilter.trim().toLowerCase();
    this.tableNames.filter(t => t.toLowerCase().includes(f))
      .forEach(t => on ? this.allowedTables.add(t) : this.allowedTables.delete(t));
    this.renderTableList();
    this.onTablesChanged();
  }

  onTablesChanged() {
    this.renderTableList();
    this.renderRelationshipForm();
    this.renderRelationshipList(); // relationships whose tables are not selected show as inactive
    this.renderQueryOptionPanels();
  }

  renderRelationshipForm() {
    const tables = this.getAvailableTables(), d = this.relDraft;
    if (!tables.includes(d.parentTable)) { d.parentTable = ''; d.parentColumn = ''; }
    if (!tables.includes(d.childTable))  { d.childTable = '';  d.childColumn = ''; }

    const fill = (id, options, current, placeholder) => {
      const el = this.$(id);
      if (!el) return;
      el.innerHTML = `<option value="">${placeholder}</option>` + options
        .map(o => `<option value="${this.escapeHtml(o)}"${o === current ? ' selected' : ''}>${this.escapeHtml(o)}</option>`)
        .join('');
    };

    fill('#cm-rel-ptable', tables, d.parentTable, 'Table');
    fill('#cm-rel-pcol', this.columnsOf(d.parentTable), d.parentColumn, 'Column');
    fill('#cm-rel-ctable', tables, d.childTable, 'Table');
    fill('#cm-rel-ccol', this.columnsOf(d.childTable), d.childColumn, 'Column');
  }

  renderRelationshipList() {
    const list = this.$('#cm-rel-list');
    if (!list) return;

    const active = new Set(this.getActiveRelationships());
    list.innerHTML = this.relationships.length
      ? this.relationships.map((r, i) => `
          <div class="cm-rel-item${active.has(r) ? '' : ' cm-inactive'}"${active.has(r) ? '' : ' title="Inactive: one of the tables is not selected"'}>
            <span><b>${this.escapeHtml(r.parentTable)}</b>.${this.escapeHtml(r.parentColumn)} (1)
              &rarr; <b>${this.escapeHtml(r.childTable)}</b>.${this.escapeHtml(r.childColumn)} (N)</span>
            <button type="button" data-remove="${i}" title="Remove">&times;</button>
          </div>`).join('')
      : '<span class="text-muted" style="font-size:11px;">No relationships: each table is queried on its own</span>';
  }

  /** True when "to" can be reached from "from" going parent -> child */
  reaches(from, to, seen = new Set()) {
    if (from === to) return true;
    if (seen.has(from)) return false;
    seen.add(from);
    return this.relationships.some(r => r.parentTable === from && this.reaches(r.childTable, to, seen));
  }

  addRelationship() {
    const { parentTable, parentColumn, childTable, childColumn } = this.relDraft;

    if (!parentTable || !parentColumn || !childTable || !childColumn)
      return AppTemplate.toast.warn('Select the parent table/column and the child table/column.');
    if (parentTable === childTable)
      return AppTemplate.toast.warn('A table cannot be related to itself.');
    if (this.relationships.some(r => r.parentTable === parentTable && r.childTable === childTable))
      return AppTemplate.toast.warn(`${parentTable} and ${childTable} are already related. Remove that relationship first.`);
    if (this.reaches(childTable, parentTable))
      return AppTemplate.toast.warn(`This would create a cycle: ${childTable} already leads to ${parentTable}.`);

    this.relationships.push({ parentTable, parentColumn, childTable, childColumn });
    this.relDraft = this.emptyDraft();
    this.renderRelationshipForm();
    this.renderRelationshipList();
    this.logSqlQueries();
  }

  removeRelationship(index) {
    this.relationships.splice(index, 1);
    this.renderRelationshipList();
    this.logSqlQueries();
  }

  /* ------------------ Filters & incremental loading ------------------ */

  static OPERATORS = [
    ['=', '='], ['!=', '!='], ['>', '>'], ['>=', '>='], ['<', '<'], ['<=', '<='],
    ['IN', 'in (a, b)'], ['NOT IN', 'not in (a, b)'], ['LIKE', 'like'], ['NOT LIKE', 'not like'],
    ['BETWEEN', 'between (a, b)'], ['IS NULL', 'is null'], ['IS NOT NULL', 'is not null'],
  ];

  emptyFilterDraft = () => ({ table: '', column: '', operator: '=', value: '', connector: 'AND' });

  /** Data type of a column when the schema provides it ('' otherwise) */
  columnType(table, column) {
    const name = (c) => typeof c === 'string' ? c : (c.column_name || c.name || c.field || String(c));
    const entry = (this.databaseSchema[table] || []).find(c => name(c) === column);
    return entry && typeof entry === 'object' ? String(entry.data_type || entry.type || entry.column_type || entry.dtype || '') : '';
  }

  /** Columns that can hold the "last update" date/time (all of them when nothing looks like one) */
  dateColumnsOf(table) {
    const all = this.columnsOf(table);
    const typed = all.some(c => this.columnType(table, c));
    const dated = all.filter(c => typed ? /date|time/i.test(this.columnType(table, c)) : /date|time|updated|modified|changed/i.test(c));
    return dated.length ? dated : all;
  }

  guessUpdateColumn(table) {
    return this.dateColumnsOf(table).find(c => /last_update|write_date|updated|modified|changed/i.test(c)) || '';
  }

  /** Filters whose table is selected and whose column exists */
  getActiveFilters() {
    const avail = new Set(this.getAvailableTables());
    return this.filters.filter(f => avail.has(f.table) && this.columnsOf(f.table).includes(f.column));
  }

  getActiveIncremental() {
    const { table, column } = this.incremental;
    return table && column && this.getAvailableTables().includes(table) && this.columnsOf(table).includes(column)
      ? { table, column } : null;
  }

  /** "a, b, 'c, d'" -> ['a', 'b', "'c, d'"] (commas inside quotes do not split) */
  splitValues(text) {
    const out = []; let cur = '', quote = '';
    for (const ch of String(text)) {
      if (quote) { cur += ch; if (ch === quote) quote = ''; }
      else if (ch === "'" || ch === '"') { quote = ch; cur += ch; }
      else if (ch === ',') { out.push(cur.trim()); cur = ''; }
      else cur += ch;
    }
    out.push(cur.trim());
    return out.filter(v => v !== '');
  }

  /** SQL literal for a typed value. Quoted text is always a string; throws when the value does not fit the column. */
  sqlLiteral(raw, type = '', forceString = false) {
    const v = String(raw).trim();
    const asString = (t) => `'${t.replace(/'/g, "''")}'`;

    const quoted = v.match(/^'([\s\S]*)'$/) || v.match(/^"([\s\S]*)"$/);
    if (quoted) return asString(quoted[1].replace(/''/g, "'"));
    if (forceString) return asString(v);

    const isNumber = /^[-+]?\d+(\.\d+)?$/.test(v), isBool = /^(true|false)$/i.test(v);
    if (/bool/i.test(type)) {
      if (!isBool) throw new Error(`"${v}" is not true or false`);
      return v.toUpperCase();
    }
    if (/^(smallint|integer|int(eger|\d*)?\b|bigint|numeric|decimal|float\d*|double|real|serial|bigserial|money|number|tinyint|mediumint)/i.test(type)) {
      if (!isNumber) throw new Error(`"${v}" is not a number (the column is ${type})`);
      return v;
    }
    if (type) return asString(v);                                       // text, date, timestamp, ...
    return isNumber ? v : (isBool ? v.toUpperCase() : asString(v));     // type unknown: infer from the text
  }

  /** SQL of one criterion. Throws an Error with a readable message when the value is not valid. */
  filterSql(f) {
    const col = `${f.table}.${f.column}`, type = this.columnType(f.table, f.column), op = f.operator;

    if (op === 'IS NULL' || op === 'IS NOT NULL') return `${col} ${op}`;

    if (op === 'IN' || op === 'NOT IN') {
      const values = this.splitValues(f.value);
      if (!values.length) throw new Error('Type at least one value, separated by commas');
      return `${col} ${op} (${values.map(v => this.sqlLiteral(v, type)).join(', ')})`;
    }
    if (op === 'BETWEEN') {
      const values = this.splitValues(f.value);
      if (values.length !== 2) throw new Error('Between needs two values: from, to');
      return `${col} BETWEEN ${this.sqlLiteral(values[0], type)} AND ${this.sqlLiteral(values[1], type)}`;
    }

    if (!String(f.value).trim()) throw new Error('Type a value');
    if (op === 'LIKE' || op === 'NOT LIKE') return `${col} ${op} ${this.sqlLiteral(f.value, '', true)}`;
    return `${col} ${op === '!=' ? '<>' : op} ${this.sqlLiteral(f.value, type)}`;
  }

  incrementalLoadCol;

  /**
   * WHERE conditions for a query that contains these tables (without the "WHERE" word).
   * Criteria are combined as written; AND binds tighter than OR, so "a AND b OR c" is "(a AND b) OR (c)".
   * The incremental clause skips rows not newer than the last run, and is ignored when the parameter is null/empty.
   */
  buildWhere(tableSet) {
    const groups = [];
    for (const f of this.getActiveFilters().filter(f => tableSet.has(f.table))) {
      let sql;
      try { sql = this.filterSql(f); } catch (err) { continue; }       // invalid criterion (e.g. loaded config): skipped
      if (!groups.length || f.connector === 'OR') groups.push([sql]); else groups[groups.length - 1].push(sql);
    }

    const inc = this.getActiveIncremental(), incremental = inc && tableSet.has(inc.table) ? inc : null;
    const clauses = [];

    if (groups.length) {
      const criteria = groups.length > 1 ? groups.map(g => `(${g.join(' AND ')})`).join(' OR ') : groups[0].join(' AND ');
      clauses.push(incremental ? `(${criteria})` : criteria);
    }
    if (incremental) {
      const param = `:${this.incrementalParam}`;
      this.incrementalLoadCol = `${incremental.table}.${incremental.column}`;
      clauses.push(`(${param} IS NULL OR ${this.incrementalLoadCol} > ${param})`);
    }else{
      this.incrementalLoadCol = null;
    }
    return clauses.join('\n  AND ');
  }

  /** Fills a <select>. options: strings or [value, label] pairs */
  fillOptions(selector, options, current, placeholder) {
    const el = this.$(selector);
    if (!el) return;
    const pairs = options.map(o => Array.isArray(o) ? o : [o, o]);
    el.innerHTML = (placeholder === undefined ? '' : `<option value="">${this.escapeHtml(placeholder)}</option>`)
      + pairs.map(([v, l]) => `<option value="${this.escapeHtml(v)}">${this.escapeHtml(l)}</option>`).join('');
    el.value = pairs.some(([v]) => v === current) ? current : (placeholder === undefined ? pairs[0]?.[0] ?? '' : '');
  }

  /** Builds the (static) skeleton of the filters and incremental panels once and wires their events */
  initQueryOptionPanels() {
    const flt = this.$('#custom-filters');
    if (flt && !flt.dataset.ready) {
      flt.dataset.ready = '1';
      flt.innerHTML = `
        <div class="cm-rel-form">
          <span class="cm-side-label">Field</span>
          <div class="cm-side"><select id="cm-flt-table"></select><select id="cm-flt-col"></select></div>
          <span class="cm-side-label">Condition</span>
          <div class="cm-side"><select id="cm-flt-op"></select><input type="text" id="cm-flt-val" autocomplete="off"></div>
          <div class="cm-side">
            <select id="cm-flt-conn" title="How this filter combines with the previous ones"><option value="AND">AND</option><option value="OR">OR</option></select>
            <button type="button" class="btn btn-primary btn-sm" id="cm-flt-add">Add filter</button>
          </div>
        </div>
        <div id="cm-flt-list" class="cm-rel-list"></div>
        <div class="cm-hint">AND is evaluated before OR. Separate values with commas for in / between. Put text in quotes to force it to be text.</div>`;

      flt.addEventListener('change', e => {
        const d = this.filterDraft;
        switch (e.target.id) {
          case 'cm-flt-table': d.table = e.target.value; d.column = ''; break;
          case 'cm-flt-col':   d.column = e.target.value; break;
          case 'cm-flt-op':    d.operator = e.target.value; break;
          case 'cm-flt-conn':  d.connector = e.target.value; break;
          default: return;
        }
        this.renderFilterForm();
      });
      flt.addEventListener('input', e => { if (e.target.id === 'cm-flt-val') this.filterDraft.value = e.target.value; });
      flt.addEventListener('keydown', e => {
        if (e.target.id === 'cm-flt-val' && e.key === 'Enter') { e.preventDefault(); this.addFilter(); }   // never submit the form
      });
      flt.addEventListener('click', e => {
        if (e.target.closest('#cm-flt-add')) return this.addFilter();
        const rm = e.target.closest('[data-remove-filter]');
        if (rm) this.removeFilter(Number(rm.dataset.removeFilter));
      });
    }

    const inc = this.$('#custom-incremental');
    if (inc && !inc.dataset.ready) {
      inc.dataset.ready = '1';
      inc.innerHTML = `
        <div class="cm-rel-form">
          <span class="cm-side-label">Last update field</span>
          <div class="cm-side"><select id="cm-inc-table"></select><select id="cm-inc-col"></select></div>
        </div>
        <div id="cm-inc-info" class="cm-hint"></div>`;

      inc.addEventListener('change', e => {
        if (e.target.id === 'cm-inc-table') {
          this.incremental = { table: e.target.value, column: this.guessUpdateColumn(e.target.value) };
        } else if (e.target.id === 'cm-inc-col') {
          this.incremental.column = e.target.value;
        } else return;
        this.renderIncremental();
        this.logSqlQueries();
      });
    }
  }

  renderQueryOptionPanels() {
    this.renderFilterForm();
    this.renderFilterList();
    this.renderIncremental();
  }

  renderFilterForm() {
    const tables = this.getAvailableTables(), d = this.filterDraft;
    if (!tables.includes(d.table)) { d.table = ''; d.column = ''; }

    this.fillOptions('#cm-flt-table', tables, d.table, 'Table');
    this.fillOptions('#cm-flt-col', this.columnsOf(d.table), d.column, 'Column');
    this.fillOptions('#cm-flt-op', CustomMappingController.OPERATORS, d.operator);

    const needsValue = d.operator !== 'IS NULL' && d.operator !== 'IS NOT NULL';
    const value = this.$('#cm-flt-val');
    if (value) {
      value.disabled = !needsValue;
      value.placeholder = { 'IN': 'a, b, c', 'NOT IN': 'a, b, c', 'BETWEEN': 'from, to', 'LIKE': '%text%', 'NOT LIKE': '%text%' }[d.operator] || 'value';
      if (!needsValue) d.value = '';
      if (value.value !== d.value) value.value = d.value;
    }

    const conn = this.$('#cm-flt-conn');
    if (conn) { conn.value = d.connector; conn.disabled = this.filters.length === 0; }   // the first filter has nothing to combine with
  }

  renderFilterList() {
    const list = this.$('#cm-flt-list');
    if (!list) return;

    const avail = new Set(this.getAvailableTables());
    const plans = this.buildQueryPlans(), inQuery = new Set(plans.flatMap(p => p.tables));

    list.innerHTML = this.filters.length
      ? this.filters.map((f, i) => {
        let text;
        try { text = this.filterSql(f); } catch (err) { text = `${f.table}.${f.column} ${f.operator} ${f.value}`; }

        const available = avail.has(f.table);
        const unused = plans.length > 0 && available && !inQuery.has(f.table);
        const note = !available ? 'Inactive: the table is not selected'
          : (unused ? 'Not applied: no query uses this table (map a field from it or relate it)' : '');

        return `<div class="cm-rel-item${note ? ' cm-inactive' : ''}"${note ? ` title="${this.escapeHtml(note)}"` : ''}>
            <span>${i ? `<b>${f.connector}</b> ` : ''}${this.escapeHtml(text)}</span>
            <button type="button" data-remove-filter="${i}" title="Remove">&times;</button>
          </div>`;
      }).join('')
      : '<span class="text-muted" style="font-size:11px;">No filters: every row is read</span>';
  }

  addFilter() {
    const d = this.filterDraft;
    if (!d.table || !d.column) return AppTemplate.toast.warn('Select the table and the column to filter on.');

    const filter = { ...d };
    try { this.filterSql(filter); } catch (err) { return AppTemplate.toast.warn(err.message); }

    this.filters.push(filter);
    this.filterDraft = { ...this.emptyFilterDraft(), connector: d.connector };
    this.renderFilterForm();
    this.renderFilterList();
    this.logSqlQueries();
  }

  removeFilter(index) {
    this.filters.splice(index, 1);
    this.renderFilterForm();
    this.renderFilterList();
    this.logSqlQueries();
  }

  renderIncremental() {
    const tables = this.getAvailableTables(), inc = this.incremental;

    this.fillOptions('#cm-inc-table', tables, inc.table, 'None (read all rows)');
    this.fillOptions('#cm-inc-col', this.dateColumnsOf(inc.table), inc.column, 'Column');
    const col = this.$('#cm-inc-col');
    if (col) col.disabled = !inc.table || !tables.includes(inc.table);

    const info = this.$('#cm-inc-info'), active = this.getActiveIncremental();
    if (info) info.textContent = active
      ? `Rows where ${active.table}.${active.column} is not newer than the last run are skipped. The pipeline passes the last run as :${this.incrementalParam}; when it is empty, nothing is skipped.`
      : (inc.table && !tables.includes(inc.table)
        ? `Inactive: ${inc.table} is not selected`
        : 'No incremental loading: every run reads all rows.');
  }

  /** Collects every {table.field} in the text, grouped by table (deduplicated). Table may be schema.table */
  extractMappedFields(text) {
    const regex = /\{([A-Za-z0-9_.-]+)\}/g, byTable = {};
    const available = this.getAvailableTables();
    let m;

    while ((m = regex.exec(text)) !== null) {
      // Resolve the real table name (case-insensitive); skip tables that are unknown or not selected
      const tableKey = this.findTablePrefix(m[1], available);
      if (!tableKey) continue;

      // Resolve the real column name; skip unknown ones
      const wanted = m[1].slice(tableKey.length + 1).toLowerCase();
      const column = this.columnsOf(tableKey).find(c => c.toLowerCase() === wanted);
      if (!column) continue;

      (byTable[tableKey] ??= new Set()).add(column);
    }
    return byTable;
  }

  /**
   * One plan per hierarchy for the tables used in the YAML.
   * The root is the table that reaches the most used tables going from "one" to "many";
   * tables in between are joined even if no field of them is mapped.
   * Returns [{ root, tables, joins, columns, sql }]
   */
  buildQueryPlans() {
    const yaml = this.editor ? this.editor.getValue() : this.yamlContent;
    const byTable = this.extractMappedFields(yaml);
    const used = Object.keys(byTable);
    if (!used.length) return [];

    const childrenOf = {};
    for (const rel of this.getActiveRelationships()) (childrenOf[rel.parentTable] ??= []).push(rel);

    // Walks from the "one" side down to the "many" side, remembering how each table was reached
    const walkDown = (root) => {
      const via = new Map([[root, null]]), order = [root];
      for (let i = 0; i < order.length; i++)
        for (const rel of childrenOf[order[i]] || [])
          if (!via.has(rel.childTable)) { via.set(rel.childTable, rel); order.push(rel.childTable); }
      return { via, order };
    };
    const better = (a, b) => { for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return a[i] > b[i]; return false; };

    const plans = [], uncovered = new Set(used);
    while (uncovered.size) {
      let best = null;
      for (const root of this.getAvailableTables()) {
        const { via, order } = walkDown(root);
        const covered = [...uncovered].filter(t => via.has(t));
        if (!covered.length) continue;
        // most used tables covered, then prefer a root that is itself used, then the smallest tree
        const rank = [covered.length, uncovered.has(root) ? 1 : 0, -order.length];
        if (!best || better(rank, best.rank)) best = { root, via, order, covered, rank };
      }
      if (!best) break;
      best.covered.forEach(t => uncovered.delete(t));
      plans.push(this.makePlan(best, byTable));
    }
    return plans;
  }

  makePlan({ root, via, order, covered }, byTable) {
    // Tables on the paths root -> each covered table
    const needed = new Set([root]);
    for (const t of covered) for (let x = t; x !== root; x = via.get(x).parentTable) needed.add(x);

    const tables = order.filter(t => needed.has(t)); // parents always before children
    const joins = tables.filter(t => t !== root).map(t => via.get(t));

    const columns = {};
    for (const t of tables) columns[t] = [...(byTable[t] || [])];
    if (this.includeJoinKeys)
      for (const j of joins) {
        const cols = columns[j.parentTable];
        if (!cols.includes(j.parentColumn)) cols.push(j.parentColumn);
      }

    const where = this.buildWhere(new Set(tables));   // filters + incremental clause of the tables in this query
    const whereSql = where ? `\nWHERE ${where}` : '';

    let sql;
    if (!joins.length) {
      sql = `SELECT ${columns[root].join(', ')} FROM ${root}${whereSql};`;
    } else {
      const select = tables.flatMap(t => columns[t].map(c => `${t}.${c} AS ${t.replace(/\W/g, '_')}__${c}`));   // alias without the schema dot
      const joinSql = joins.map(j => `LEFT JOIN ${j.childTable} ON ${j.childTable}.${j.childColumn} = ${j.parentTable}.${j.parentColumn}`);
      const orderBy = [...new Set(joins.map(j => `${j.parentTable}.${j.parentColumn}`))];   // keeps children grouped under their parent
      const from = `${root}\n${joinSql.join('\n')}${whereSql}\n ORDER BY ${this.incrementalLoadCol ? `${this.incrementalLoadCol}` : orderBy.join(', ')}`;
      sql = `SELECT ${select.join(', ')}${this.incrementalLoadCol ? `, ${this.incrementalLoadCol} AS __e2e_mapped_incr_col__` : ''}\n FROM ${from};`;
    }

    return { root, tables, joins, columns, where, sql };
  }

  /** Returns { rootTable: 'SELECT ...' } (one query per hierarchy) */
  buildSqlQueries() {
    const queries = {};
    for (const plan of this.buildQueryPlans()) queries[plan.root] = plan.sql;
    return queries;
  }

  /** Runs after each field selection / relationship change: prints the SQL and then the XML */
  logSqlQueries() {
    const plans = this.buildQueryPlans();
    this.dataQuery = this.buildSqlQueries();

    console.log(plans.length
      ? '[CustomMapping] Generated SQL:\n' + plans.map(p => p.sql).join('\n\n')
      : '[CustomMapping] No {table.field} mappings yet.');

    for (const p of plans)
      if (p.joins.length)
        console.log('[CustomMapping] Hierarchy: ' + p.joins.map(j => `${j.parentTable}(1) -> ${j.childTable}(N)`).join(', '));

    if (plans.some(p => p.where.includes(`:${this.incrementalParam}`)))
      console.log(`[CustomMapping] Query parameter :${this.incrementalParam} = date/time of the last run (null or empty = no incremental filter)`);

    this.renderFilterList();   // which filters are used depends on the mapped tables
    this.logXml();   // prints the XML, or the YAML error if it can't be converted
  }

  /* ---------------------------- XML -> YAML ---------------------------- */
  /** XML -> YAML (fast-xml-parser builds the object, js-yaml dumps it) */
  xmlToYaml(xml) {
    const cleanedXml = xml.replace(/^\uFEFF/, '').trimStart();
    const valid = XMLValidator.validate(cleanedXml);
    if (valid !== true) throw new Error(valid?.err?.msg || 'Invalid XML');

    const obj = new XMLParser({
      ignoreDeclaration: true, // drop <?xml ... ?>
      parseTagValue: false, // keep every value as text
      trimValues: true
    }).parse(xml);

    return jsyaml.dump(obj, { indent: 2, lineWidth: -1, noRefs: true })
      .replace(/: ''$/gm, ':')                                            // empty element -> "Key:"
      .replace(/: '(\{[A-Za-z0-9_.-]+\.[A-Za-z0-9_]+\})'$/gm, ': $1');     // keep {table.field} unquoted
  }

  /** Shows the original XML on the right side (no regeneration) */
  showSourceXml() {
    if (!this.xmlEditor) return;
    this.xmlEditor.setValue(this.xmlContent);
    const status = this.$('#custom-xml-status');
    if (status) { status.textContent = 'Showing the source XML'; status.style.color = '#555'; }
  }

  /** @returns { CustomMappingController } */ static instance(){ return this; }

  /** Public: load an XML (e.g. a saved template). Fills the YAML editor and shows the XML as-is. */
  loadXml(xml) {
    const yaml = this.xmlToYaml(xml); // throws on invalid XML, nothing is changed in that case
    this.xmlContent = xml, this.yamlContent = yaml;

    if (this.editor) {
      this.editor.setValue(yaml);
      clearTimeout(this._xmlTimer); // setValue schedules a regeneration; keep the original XML instead
    }
    this.showSourceXml();
  }

  /* ---------------------------- YAML -> XML ---------------------------- */
  /** Auto-quotes bare {table.field} values (they'd parse as YAML flow mappings), then parses. */
  yamlToObject(yaml) {
    // any value that is just "{...}" (no quotes inside), optionally followed by a comment
    const rgx = /^([ \t]*(?:-[ \t]+)?[^\s:#][^\n]*?:[ \t]+)(\{[^{}"'\n]*\})[ \t]*(?:#.*)?$/gm
    const safe = yaml.replace(/\r\n?/g, '\n').replace(rgx,'$1"$2"');
    return jsyaml.load(safe);
  }

  /** Safety net: a flow mapping like {"customers.id": null} is really the placeholder {customers.id} */
  placeholderOf(value) {
    if (value === null || typeof value !== 'object' || Array.isArray(value)) return null;
    const keys = Object.keys(value);
    if (keys.length !== 1 || value[keys[0]] !== null) return null;
    return /^[A-Za-z0-9_.-]+\.[A-Za-z0-9_]+$/.test(keys[0]) ? `{${keys[0]}}` : null;
  }

  /** "loop", "loop_2", ... are the <loop> wrappers (unique keys so several loops can sit at the same level) */
  isLoopKey = (key) => /^loop(_\d+)?$/.test(String(key));

  xmlName = (key) => String(key).replace(/[^A-Za-z0-9_.-]/g, '_').replace(/^([^A-Za-z_])/, '_$1');

  escapeXml = (v) =>  String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

  nodeToXml(key, value, level) {
    const pad = '  '.repeat(level), tag = this.isLoopKey(key) ? 'loop' : this.xmlName(key);

    // Arrays repeat the element once per item
    if (Array.isArray(value)) return value.map(v => this.nodeToXml(key, v, level)).join('\n');

    const placeholder = this.placeholderOf(value);
    if (placeholder) return `${pad}<${tag}>${this.escapeXml(placeholder)}</${tag}>`;

    if (value !== null && typeof value === 'object') {
      const inner = Object.entries(value).map(([k, v]) => this.nodeToXml(k, v, level + 1)).join('\n');
      return inner ? `${pad}<${tag}>\n${inner}\n${pad}</${tag}>` : `${pad}<${tag}></${tag}>`;
    }

    return `${pad}<${tag}>${value == null ? '' : this.escapeXml(value)}</${tag}>`;
  }

  yamlToXml(yaml) {
    const data = this.yamlToObject(yaml);
    if (data === null || typeof data !== 'object' || Array.isArray(data))
      throw new Error('The YAML root must be a mapping (key: value)');

    const e = Object.entries(data);
    const single = e.length === 1 && e[0][1] !== null && typeof e[0][1] === 'object' && !Array.isArray(e[0][1]);

    const body = single
      ? this.nodeToXml(e[0][0], e[0][1], 0) // single top key becomes the root
      : this.nodeToXml('DataMapping', data, 0); // otherwise wrap it

    return `<?xml version="1.0" encoding="UTF-8"?>\n${body}`;
  }

  /** silent = true while typing (half-written YAML is expected to be invalid) */
  logXml(silent = false) {
    const yaml = this.editor ? this.editor.getValue() : this.yamlContent;
    try {
      const xml = this.yamlToXml(yaml);
      console.log('[CustomMapping] Generated XML:\n' + xml);
      return xml;
    } catch (err) {
      if (!silent) console.warn('[CustomMapping] Invalid YAML:', err.message);
      return null;
    }
  }
}