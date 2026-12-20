import { FormHelper, InParams } from "../../../../@still/helper/form.js";
import { WorkspaceService } from "../../../services/WorkspaceService.js";
import { CatalogForm } from "../CatalogForm.js";

export class CatalogEndpointType {

    /** @type { String } */
	apiEndpointPath;
    
    /** @type { String } */
	apiEndpointPathPK;
    
    /** @type { String } */
	paginationStartField;
    
    /** @type { String } */
	paginationLimitField;
    
    /** @type { String } */
	paginationRecPerPage; 

    /** @type { String } */
	apiEndpointDS;

}

export class EndpointGroupType {
    /** @type { Array } */
    fieldList;

    /** @type { CatalogForm } */
    component;
    
    /** @type { CatalogForm } */
    endpointCounter;
    
    /** @type { Array } */
    paginateFields;
    
    /** @type { CatalogEndpointType } */
    details;
}


function getApiSecretFields() {
    const apiFormContainer = 'catalog-form-secret-api';
    let fields = `.${apiFormContainer} .api-tkn-field, .${apiFormContainer} .hidden-tkn-secret-value-api, .api-tkn-lbl`;
    const bearerTokenFields = document.querySelectorAll(fields);

    fields = `.${apiFormContainer} .api-key-field, .${apiFormContainer} .hidden-secret-value-api, .api-key-lbl`;
    const apiKeyFields = document.querySelectorAll(fields);

    fields = `.${apiFormContainer} .user-cred-field, .${apiFormContainer} .hidden-user-cred-secret-value-api, .user-cred-lbl`;
    const userCredsFields = document.querySelectorAll(fields);
    return { bearerTokenFields, apiKeyFields, userCredsFields };
}

export function onAPIAuthChange(type = null) {

    const { bearerTokenFields, apiKeyFields, userCredsFields } = getApiSecretFields();
    if (type == null || type == "") {
        [...bearerTokenFields, ...apiKeyFields, ...userCredsFields].forEach(field => {
            field.style.display = 'none';
            if (field.nodeName === 'INPUT') field.removeAttribute('required');
        });
        return;
    }

    if (type === 'bearer-token') {
        bearerTokenFields.forEach(field => {
            field.style.display = '';
            if (field.nodeName === 'INPUT') field.setAttribute('required', true);
        });
        [...apiKeyFields, ...userCredsFields].forEach(field => {
            field.style.display = 'none';
            if (field.nodeName === 'INPUT') field.removeAttribute('required');
        });
    } else if (type === 'api-key') {
        [...bearerTokenFields, ...userCredsFields].forEach(field => {
            field.style.display = 'none';
            if (field.nodeName === 'INPUT') field.removeAttribute('required');
        });
        apiKeyFields.forEach(field => {
            field.style.display = '';
            if (field.nodeName === 'INPUT') field.setAttribute('required', true);
        });
    } else {
        [...bearerTokenFields, ...apiKeyFields].forEach(field => {
            field.style.display = 'none';
            if (field.nodeName === 'INPUT') field.removeAttribute('required');
        });
        userCredsFields.forEach(field => {
            field.style.display = '';
            if (field.nodeName === 'INPUT') field.setAttribute('required', true);
        });   
    }
    return type;
}

export function viewSecretValue(fieldContainer, dataBaseSettingType, selectedSecretType) {

    let type = 'catalog-form-secret-api', secretType = '-api';
    if (dataBaseSettingType !== null && selectedSecretType != 2) {
        type = dataBaseSettingType == 1 ? 'catalog-form-db-fields' : 'catalog-form-secret-group';
        secretType = dataBaseSettingType == 1 ? '-db' : '';
    }

    const clsName = fieldContainer == 'initial' ? `.initial-secret-field${secretType}` : `.${type} .${fieldContainer}`;
    const currentVal = document.querySelector(`${clsName} input`).type;

    if (currentVal == 'text') {
        document.querySelector(`${clsName} input`).type = 'password';
        document.querySelector(`${clsName} img`).src = 'app/assets/imgs/view-svgrepo-com.svg';
    } else {
        document.querySelector(`${clsName} input`).type = 'text';
        document.querySelector(`${clsName} img`).src = 'app/assets/imgs/view-hide-svgrepo-com.svg';
    }

}

export function markOrUnmarkAPICatalogRequired() {
    document.querySelectorAll('.catalog-form-secret-api .use-pagination-field')
        .forEach(field => {
            if (value) // Mark fields as required
                field.querySelector('input')?.setAttribute('required', true);
            else // Unmark fields as required
                field.querySelector('input')?.removeAttribute('required');
            field.style.display = value ? '' : 'none';
        });
}


/**
 * @param { CatalogForm } component 
 * @param { CatalogEndpointType } details
 */
export function handleAddEndpointField(endpointCounter, component, details, disabled = false) {

    /** @type { EndpointGroupType } */
    const self = { fieldList: [], component, endpointCounter, paginateFields: [], details };
    const fieldSet = document.createElement('fieldset'), legend = document.createElement('legend');
    let fullEndpointPath = '';

    if(details){
        const path = details.apiEndpointPath;
        const offset = details.paginationStartField;
        const limit = details.paginationLimitField;
        const batchSize = details.paginationRecPerPage;
        fullEndpointPath = parseEndpointPath(path, offset, limit, batchSize);
    }

    legend.innerHTML = `
        Endpoint  ${endpointCounter}
        <span style="font-weight: normal;" id="fullEndpointPath${endpointCounter}">
        ${fullEndpointPath}
        </span>
    `;

    fieldSet.appendChild(legend);
    fieldSet.className = `endpointSettings${endpointCounter}`;

    const dataSetting = document.createElement('div');
    dataSetting.className = 'endpoint-data-setting';

    const formGroup1 = document.createElement('div'), formGroup2 = document.createElement('div'), 
          formGroup3 = document.createElement('div'), formGroup4 = document.createElement('div');
    formGroup1.className = 'form-group use-pagination-field', formGroup2.className = 'form-group use-pagination-field', 
    formGroup3.className = 'form-group use-pagination-field', formGroup4.className = 'form-group use-pagination-check';

    const addParamsBtn = document.createElement('span');
    addParamsBtn.className = `add-api-param-btn`;
    addParamsBtn.textContent = ' (+ Params)';
    addParamsBtn.onclick = () => component.showEditor(endpointCounter);

    const pathLbl = document.createElement('label');
    pathLbl.appendChild(document.createTextNode('Path'));
    pathLbl.appendChild(addParamsBtn);

    formGroup1.insertAdjacentElement('beforeend', pathLbl);

    const delEntpointBtn = document.createElement('div');
    delEntpointBtn.className = 'del-endpoint-setting-icon';
    delEntpointBtn.innerText = 'Remove';
    if(disabled === false)
        fieldSet.appendChild(delEntpointBtn);

    // Creates the field for entering the endpoint
    let fieldName = `apiEndpointPath${endpointCounter}`;
    const endpointField = newStilComponentField(self, 
        { fieldName, required: true, placeholder: 'e.g. /transaction/paginate', className: ' endpoint-input', disabled }
    );
    formGroup1.insertAdjacentHTML('beforeend', endpointField);

    // Creates the field for entering the endpoint data selector
    fieldName = `apiEndpointDS${endpointCounter}`;
    const disableFlag = disabled == false ? (component.whatApiConfigType === 2 ? true : false) : disabled;
    const primaryDataSelector = newStilComponentField(self, { placeholder: 'e.g. result', fieldName, className: 'apiEndpointDS-field', disabled: disableFlag });
    formGroup2.insertAdjacentHTML('beforeend', `<label>Data Selector</label>${primaryDataSelector}`);

    // Creates the field for entering the endpoint data primary key
    fieldName = `apiEndpointPathPK${endpointCounter}`;
    const primaryKeyField = newStilComponentField(self, 
        { placeholder: 'e.g. transactionId', fieldName, className: ' endpoint-pk-input', disabled }
    );
    formGroup3.insertAdjacentHTML('beforeend', `<label>Primary key</label>${primaryKeyField}`);
    
    addPaginateOption(self, formGroup4, endpointCounter, component, disabled);

    dataSetting.appendChild(formGroup1);
    dataSetting.appendChild(formGroup2);
    dataSetting.appendChild(formGroup3);
    dataSetting.appendChild(formGroup4);

    fieldSet.appendChild(dataSetting);
    
    component.dynamicEndpointsDelButtons.push(delEntpointBtn);
    delEntpointBtn.onclick = function(){
        for(const fieldName of self.fieldList){
            FormHelper.delField(component, component.formRef, fieldName);
        }
        if(component.endpointCounter.value > 1)
            component.endpointCounter = component.endpointCounter.value - 1;
        fieldSet.remove();
    }

    fieldSet.insertAdjacentHTML('beforeend',`<div class="api-code-editor-placeholder${endpointCounter}"></div>`);
    document.querySelector(`.catalog-form-secret-api .endpoint-group-config`).appendChild(fieldSet);

    if(details){
        if(details.paginationLimitField != ''){
            addPaginateEndpoint(self,endpointCounter);
            const yesRadioButton = document.querySelector(`input[name="endpointField${endpointCounter}"]`);
            yesRadioButton.checked = true, 1000;
        }
    }

}

/** @param { EndpointGroupType } self */
function newStilComponentField(self, { fieldName, placeholder = '', required, className, paginateField, disabled }){

    /** @type { InParams } */
    const settings = { required: required != true ? false : true, placeholder, value: null, disabled: disabled };
 
    if(self.details){        
        const fieldCategory = fieldName.slice(0, fieldName.length - 1);
        settings.value = self.details[fieldCategory];
    }
    
    if(paginateField) self.paginateFields.push(fieldName);

    if(className) {
        if(settings.className) settings.className += ' '+className;
        else settings.className += className;
    }
    if(required) settings.required = required;
    
    self.fieldList.push(fieldName);

    const field = FormHelper.newField(self.component, self.component.formRef, fieldName, settings.value)
        .input(settings)
        .element;

    const id = self.endpointCounter;
    self.component[fieldName].onChange(() => updateDynamicEndpoint(id, self.component));

    return field;

}

export function parseEndpointPath(path,offset,limit,batchSize){

    let fullEndpointPath = '';

    if(!['',null,undefined].includes(path)){
	    fullEndpointPath = `→ ${path} `;
	if(offset)
		fullEndpointPath = `→ ${path+''+(path.includes('?') ? '&' : '?')}${offset.search(/\=[0-9]{0,}/) > -1 ? offset : `${offset}=0`} `
	if(limit)
			fullEndpointPath = `→ ${path+''+(path.includes('?') ? '&' : '?')}?${offset.search(/\=[0-9]{0,}/) > -1 ? offset : `${offset}=0`}&${limit}=${batchSize} `;
	}else
		fullEndpointPath = '';
    
    return fullEndpointPath;
}

/**
 * @param { int } id //Represents the endpoint id/positions 
 * @param { CatalogForm } component 
 */
function updateDynamicEndpoint(id, component){
    
	const path = component['apiEndpointPath'+id].value;
	const offset = component['paginationStartField'+id]?.value;
	const limit = component['paginationLimitField'+id]?.value;
	const batchSize = component['paginationRecPerPage'+id]?.value;
	const fullEndpointPath = parseEndpointPath(path,offset,limit,batchSize);

    document.getElementById(`fullEndpointPath${id}`).innerText = fullEndpointPath;
}

/** @param { EndpointGroupType } self */
function addPaginateOption(self, formGroup, endpointCounter, component, disabled){

    formGroup.insertAdjacentHTML('afterbegin', `<label>Use pagination</label>`);
    const paginateRadioButtonContainer = document.createElement('div');
    paginateRadioButtonContainer.classList = 'use-pagination-check-group';
    const yesRadio = document.createElement('input'), noRadio = document.createElement('input');

    yesRadio.disabled = disabled, noRadio.disabled = disabled;
    yesRadio.type = 'radio', noRadio.type = 'radio', noRadio.checked = true;
    yesRadio.name = `endpointField${endpointCounter}`, noRadio.name = `endpointField${endpointCounter}`;

    paginateRadioButtonContainer.appendChild(yesRadio);
    paginateRadioButtonContainer.insertAdjacentText('beforeend','Yes');
    paginateRadioButtonContainer.appendChild(noRadio);
    paginateRadioButtonContainer.insertAdjacentText('beforeend','No');
    formGroup.appendChild(paginateRadioButtonContainer);

    yesRadio.onclick = () => addPaginateEndpoint(self, endpointCounter);

    noRadio.onclick = () => delPaginateEndpoint(self, endpointCounter);

}

/** @param { EndpointGroupType } self */
export function addPaginateEndpoint(self, endpointCounter){
    addPaginateFields(self, endpointCounter);
    document.querySelector(`.endpointFieldGrp${endpointCounter}`).style.display = '';
}

/** @param { EndpointGroupType } self */
export function delPaginateEndpoint(self, endpointCounter){

    const component = self.component;
    for(const fieldName of self.paginateFields)
        FormHelper.delField(component, component.formRef, fieldName);
    document.querySelector(`.endpointFieldGrp${endpointCounter}`).remove();
    
}

/** @param { EndpointGroupType } self */
function addPaginateFields(self, endpointCounter){

    self.paginateFields = [];

    const paginateSetting = document.createElement('div');
    paginateSetting.className = `endpoint-paginate-setting endpointFieldGrp${endpointCounter}`

    const formGroup4 = document.createElement('div'), formGroup5 = document.createElement('div'), formGroup6 = document.createElement('div');
    formGroup4.className = 'form-group use-pagination-field',
        formGroup5.className = 'form-group use-pagination-field',
        formGroup6.className = 'form-group use-pagination-field';

    // Creates the field for entering the name of the pagination offset filend name
    let fieldName = `paginationStartField${endpointCounter}`;
    const offsetFieldName = newStilComponentField(self, { placeholder: 'e.g. offset', fieldName, paginateField: true });
    formGroup4.insertAdjacentHTML('afterbegin', `<label>Offset field name</label>${offsetFieldName}`);

    // Creates the field for entering the name of the pagination limit filend name
    fieldName = `paginationLimitField${endpointCounter}`;
    const limitFieldName = newStilComponentField(self, { placeholder: 'e.g. limit', fieldName, paginateField: true });
    formGroup5.insertAdjacentHTML('afterbegin', `<label>Limit field name</label>${limitFieldName}`);

    // Creates the field for entering the name of the pagination record per page
    fieldName = `paginationRecPerPage${endpointCounter}`;
    const recordPerPage = newStilComponentField(self, { placeholder: 'e.g. 1000', fieldName, paginateField: true });
    formGroup6.insertAdjacentHTML('afterbegin', `<label>Records per page</label>${recordPerPage}`);

    paginateSetting.appendChild(formGroup4);
    paginateSetting.appendChild(formGroup5);
    paginateSetting.appendChild(formGroup6);

    document.querySelector(`.api-code-editor-placeholder${endpointCounter}`).insertAdjacentElement(
        'beforebegin', paginateSetting
    );

}


export function showHidePaginateEndpoint(endpointCounter, show = false){

    const paginateFieldsContainer = document.querySelector(`.endpointFieldGrp${endpointCounter}`);
    const paginateFields = document.querySelectorAll(`.endpointField${endpointCounter}`);

    if(show){
        paginateFieldsContainer.style.display = '';
        paginateFields.forEach(field => {
            field.setAttribute('required', true);
            field.style.display = '';
        });
    }else{
        paginateFieldsContainer.style.display = 'none';
        paginateFields.forEach(field => {
            field.removeAttribute('required');
            field.style.display = 'none';
        });
    }
}

export function generateDsnDescriptor(host,port,serviceName){
    return `(DESCRIPTION=(RETRY_COUNT=20)(RETRY_DELAY=3)(ADDRESS=(PROTOCOL=tcps)(HOST=${host})(PORT=${port}))(CONNECT_DATA=(SERVICE_NAME=${serviceName}))(SECURITY=(SSL_SERVER_CERT_DN_MATCH=YES)))`;
}

export function handleShowHideWalletFields(show = null){    
    document.querySelectorAll('.oracle-wallet-element').forEach(elm => {
        if(show === true){
            elm.style.display = '';
            elm.setAttribute('required',true);
        }else{            
            elm.style.display = 'none';
            elm.removeAttribute('required');
            elm.removeAttribute('(required)');
        }
    });
}

function disableTestBtn(obj){
    const btn = document.querySelector('.connectio-test-status');
    btn.parentElement.disabled = true;
    obj.checkConnection = 'in-progress';
    return btn
}

function enableTestBtn(btn, obj, result){
    btn.style.background = result ? 'green' : 'red';
    obj.checkConnection = '';
    btn.parentElement.disabled = false;
}
/** @param {CatalogForm} obj  */
export function handleOnInitOnchange(obj){

	obj.dbEngine.onChange(dbEngine => {

        const secretName = document.querySelector('.before-secrets').nextElementSibling;
        const secretVal = secretName.nextElementSibling;
        
        const dbInputs = document.querySelectorAll('.no-remote-config input, .no-remote-config select');
        const remotConfigInputs = document.querySelectorAll('.remote-config input, .remote-config select');
        const remotConfigGroup = document.querySelectorAll('.remote-config');
        const dbGroup = document.querySelectorAll('.no-remote-config');

        if(dbEngine == 'remote-access'){
            dbInputs.forEach(inpt => { inpt.removeAttribute('required'); inpt.removeAttribute('(required)'); });
            [secretName, secretVal].forEach(el => el.querySelector('input').removeAttribute('required'));
            
            remotConfigInputs.forEach(inpt => inpt.setAttribute('required', true));
            [...dbGroup, secretName, secretVal].forEach(el => { el.style.display = 'none' });
            remotConfigGroup.forEach(el => { el.style.display = '' });
        }else{
            dbInputs.forEach(inpt => inpt.setAttribute('required', true));
            [secretName, secretVal].forEach(el => el.querySelector('input').setAttribute('required', true));

            remotConfigInputs.forEach(inpt => { inpt.removeAttribute('required'); inpt.removeAttribute('(required)'); });
            [...dbGroup, secretName, secretVal].forEach(el => { el.style.display = '' });
            remotConfigGroup.forEach(el => { el.style.display = 'none' });
        }

		if(dbEngine == 'oracle-database-plugin')
			return obj.showServiceNameLbl = true;
		obj.showServiceNameLbl = false;
	});

	obj.kvSecretType.onChange(val => {
		obj.showTestConnection = false;
		document.querySelectorAll('.secret-bucket-url-field').forEach(elm => elm.style.display = 'none');
		document.querySelectorAll('.kv-secret-type').forEach(elm => {
			elm.style.display = elm.classList.contains(val) ? '' : 'none';
			if(elm.classList.contains(val)) obj.showTestConnection = true;
		});

		document.querySelectorAll('.s3-access-and-secret-keys')[1].querySelector('input').value = '';
		document.querySelector('.secret-first-key-setting').value = '';
        document.querySelectorAll('.s3-access-and-secret-keys')[1].querySelector('input').disabled = false;
        document.querySelector('.secret-first-key-setting').disabled = false;

		if(['s3-access-and-secret-keys'].includes(val)){
			document.querySelectorAll('.secret-bucket-url-field').forEach(elm => elm.style.display = '');
			document.querySelectorAll('.s3-access-and-secret-keys')[1].querySelector('input').value = 'ACCESS_SECRET_KEY';
			document.querySelectorAll('.s3-access-and-secret-keys')[1].querySelector('input').disabled = true;
			document.querySelector('.secret-first-key-setting').disabled = true;
			obj.firstKey = 'ACCESS_KEY';
		}
	});

}


/**
 * 
 * @param { CatalogForm } obj 
 */
export async function testConnection(obj, secretType, isDbConnEditing){

    if(secretType == 1){
        const [btn, r, c] = [disableTestBtn(obj), obj.dbEngine.value === 'remote-access', obj.getSecConfig];
		const result = obj.dataBaseSettingType == 2
			? await WorkspaceService.testConnectWithKVSecret(obj)
			: await WorkspaceService.testDbConnection(
                { env: obj.getDynamicFields(), dbConfig: !r && c(), remoteServer: r && c() }, obj.isDbConnEditing, r
            );
        enableTestBtn(btn, obj, result);
    }
    
    if(secretType == 2){
        let btn = disableTestBtn(obj), response = {};
        let { apiEndpointPath1, apiEndpointPathPK1, apiEndpointDS1 } = obj;
        apiEndpointPath1 = apiEndpointPath1.value, 
        apiEndpointPathPK1 = apiEndpointPathPK1.value, 
        apiEndpointDS1 = apiEndpointDS1.value;
        const endpoints = { ...obj.parseAPICatalogFields(), apiEndpointPath1, apiEndpointPathPK1, apiEndpointDS1 };
        let payload = { endpoints, baseUrl: obj.apiBaseUrl.value, keyName: obj.apiKeyName.value }

        if(obj.whatApiConfigType === 2){
            const { odooDB, odooUser, odooPassword } = obj;
            payload = { ...payload, odooDB: odooDB.value, odooUser: odooUser.value, odooPassword: odooPassword.value, odooConfig: true };
            response = await WorkspaceService.testAPIConnection(payload, obj.endPointEditorContent);
        }else{
            if(['api-key','bearer-token'].includes(obj.apiAuthType) === false) 
                response = await WorkspaceService.testAPIConnection(payload, obj.endPointEditorContent);
            if(obj.apiAuthType === 'api-key')
                response = await WorkspaceService.testAPIConnection({ apiKeyValue: obj.apiKeyValue.value, ...payload }, obj.endPointEditorContent);
            else if(obj.apiAuthType === 'bearer-token')
                response = await WorkspaceService.testAPIConnection({ apiTknValue: obj.apiTknValue.value, ...payload }, obj.endPointEditorContent);
        }

        document.querySelector('.APITestResponse').innerHTML = response.content;
        document.querySelector('.APITestResponse').classList.add('APITestResponse-show');
        enableTestBtn(btn, obj, (response.errors == 0 || response.errors === undefined));
    }

}

export function parseJSON(content){
    return content.replaceAll('\n','<br>')
            .replaceAll('\t'.repeat(1),'&nbsp;&nbsp;')
            .replaceAll('\t'.repeat(2),'&nbsp;&nbsp;'.repeat(2))
            .replaceAll('\t'.repeat(3),'&nbsp;&nbsp;'.repeat(3))
            .replaceAll('\t'.repeat(4),'&nbsp;&nbsp;'.repeat(4))
            .replaceAll('\t'.repeat(5),'&nbsp;&nbsp;'.repeat(5))
            .replaceAll('\t'.repeat(6),'&nbsp;&nbsp;'.repeat(6));
}


export function expoandApiTestData(contentId){
    const container = document.getElementById(contentId);

    if(container.style.display === 'none'){
        container.parentElement.querySelector('span').innerHTML = 'Hide data';
        return container.style.display = '';
    }
    container.parentElement.querySelector('span').innerHTML = 'Show data';
    container.style.display = 'none';
}

export function changeType(obj, connectionType = null, groupType = 'regular'){

    if(![null,undefined].includes(connectionType)) obj.dataBaseSettingType = connectionType;
	obj.showAddSecrete = true;
	if(connectionType == 1){
		if(!obj.isDbFirstCall) {
			obj.addSecreteGroup(true); 
            obj.isDbFirstCall = true;
            document.querySelector('.db-connection-name').setAttribute('required', true);
		}
		document.querySelectorAll('.catalog-form-db-fields input:not(.no-required), .catalog-form-db-fields select').forEach(inpt => inpt.setAttribute('required', true));
		document.querySelectorAll('.catalog-form-secret-group input').forEach(inpt => {
			inpt.removeAttribute('required');
			inpt.removeAttribute('(required)');
		});
		obj.showTestConnection = true;
	}else{
        document.querySelector('.db-connection-name').removeAttribute('required');
		document.querySelectorAll('.catalog-form-db-fields input, .catalog-form-db-fields select').forEach(inpt => {
			inpt.removeAttribute('required'); inpt.removeAttribute('(required)');
		});

        // Make all inputs no required to assign accordingly right after
        for(const inpt of document.querySelectorAll('.catalog-form-secret-group input')) inpt.removeAttribute('required');
        
        //secret-bucket-url-field
        if(groupType === 'regular'){
            document.querySelectorAll('.catalog-form-secret-group input')
            .forEach(inpt => {
                if(!(inpt.classList.contains('secret-bucket-url-field') || inpt.classList.contains('bucket-input'))) 
                    inpt.setAttribute('required', true)
            });
        }
        
        if(groupType === 's3-access-and-secret-keys')
            document.querySelectorAll('.catalog-form-secret-group input').forEach(inpt => inpt.setAttribute('required', true));
        
		obj.showTestConnection = false;
	}
    if(connectionType == 2) obj.kvSecretType = 'regular';
}

