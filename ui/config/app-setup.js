import { StillAppMixin } from "../@still/component/super/AppMixin.js";
import { Components } from "../@still/setup/components.js";
import { AppTemplate } from "./app-template.js";
import { Workspace } from "../app/components/workspace/Workspace.js";
import { Login } from "../app/components/auth/Login.js";
import { UserService } from "../app/services/UserService.js";
import { Assets } from "../@still/util/componentUtil.js";

export class StillAppSetup extends StillAppMixin(Components) {

    constructor() {
        super();
        this.setHomeComponent(Workspace);
        const isCloud = window.location.href.toString().startsWith('dlt-c.cloud') 
            || window.location.hostname.toString().startsWith('mvp2.e2e-data.com');

        if(isCloud) 
            this.cloudEnv();
        else 
            this.localEnv();
        this.loadBundle();
        
        this.prefetchComponent();
        this.prefetchStyleSheet();
        this.earlyImports();
    }

    prefetchComponent(){
        this.addPrefetch({
            component: '@treeview/StillTreeView',
            assets: ["tree-view.css"]
        });
        this.addPrefetch({ component: 'LogQueryDisplay' })
        this.runPrefetch();
    }

    prefetchStyleSheet(){
        setTimeout(async () => {
            await Assets.import({ path: '/app/assets/css/movable-popup.css' })
        });
    }

    earlyImports(){
        // This imports the G6 CommonJS module which is used by the DatabaseDiagram.js 
        (async () => await Assets.import({ path: 'app/components/dataviz/diagram/g6.js', type: 'js' }))()
    }

    // `make dev` serves the UI through nginx on https://localhost:8443, where the
    // API and the websocket are same-origin (/api and /pipeline). `st serve` keeps
    // serving it over plain http, which still talks to the backend on :8000.
    localEnv = () => this.setConfigFile(
        window.location.protocol === 'https:' ? 'dev-https' : 'dev'
    );

    loadBundle = () => this.setBundle('pt');

    cloudEnv(){ /* Will use the default.json condigurations file */ }

    async init() {
        if((await UserService.isAuthenticated()))
            this.setAuthN(true);

        return this.isAuthN() ? await AppTemplate.newApp() : new Login();
    }

}