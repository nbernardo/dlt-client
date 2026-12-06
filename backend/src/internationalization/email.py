space = '<br>&nbsp;&nbsp;&nbsp;&nbsp;- '
e2e_footer = '''
<br><br><br>
<img 
  src="https://bold-water-114.linkyhost.page" 
  alt="e2e-Data — Transversality, efficiency & intelligence" 
  width="300" 
  style="display: block; border: 0; max-width: 100%; height: auto;" 
/>
'''

labels = {
    'PT': {
        'TBL_MAIN_HEAD': 'Tabelas processadas',
        'TBL_TABLE_HEAD_LBL': 'Tabela',
        'TBL_REC_HEAD_LBL': 'Total de registos',
        'PPLINE_SUCCESS': 'Pipeline executado com sucesso',
        'PPLINE_START': 'Iníciou em:',
        'PPLINE_END': 'Terminou em:',
        'PPLINE_TIME': 'Timestamp:',
        'SBJCT_PREFX': 'Concluído com sucesso | ',
        'SBJCT_SFFIX': '',      
        'PPLINE_FAIL_EXEC_SBJ_SFX': '',      
        'PPLINE_FAIL_EXEC_SBJ_PFX': 'Erro ao executar o pipeline',
        'PPLINE_FAIL_TXT': f'''
            <h2>Houve um erro na execucao do pipeline: </h2>{space}Pipeline: {{pp_name}}{space}Iníciou em: {{sdate}}{space}Timesnamp: {{tstamp}}
        ''',
        'PPLINE_OPER_FAIL_TXT': f'''
            <h3 style="color:red;">Houve um erro na execucao operacional do pipeline: </h3>{space}Pipeline: {{pp_name}}{space}Iníciou em: {{sdate}}{space}Timesnamp: {{tstamp}}<br><br>{{error}}{e2e_footer}
        ''',
        'PPLINE_OPER_SUCCESS_TXT': f'''
            <h3>Pipeline "<i>{{pp_name}}</i>" executado com sucesso </h3>{space}Iníciou em: {{sdate}}{space}Timesnamp: {{tstamp}}<br><br>{{success}}
        ''',
        'SUCCESS_OPR_MSG': f'Mapeamento de {{count_records}} registos realizados com sucesso.{e2e_footer}',
        'IN_SUCCESS_OPR_MSG': f'Pipeline "{{pp_name}}" executado com sucesso.<br>Resumo:{space}{{errs}} Erros{space}{{warns}} Advertencias{e2e_footer}',
        'ERROR_OPR_MSG': f'Erro ao buscar dados para o pipeline {{pp_name}} pelas {{sdate}} horas {e2e_footer}',
        'IN_ERROR_OPR_MSG': f'Erro ao executar o Pipeline "{{pp_name}}".<br>Resumo:{space}{{errs}} Erros{space}{{warns}} Advertencias{e2e_footer}',
    },
    'EN': {
        'TBL_MAIN_HEAD': 'Ingested tables',
        'TBL_TABLE_HEAD_LBL': 'Table name',
        'TBL_REC_HEAD_LBL': 'Total records',
        'PPLINE_SUCCESS': 'Pipeline execution success',
        'PPLINE_START': 'Start time:',
        'PPLINE_END': 'End time:',
        'PPLINE_TIME': 'Timestamp:',
        'SBJCT_PREFX': 'Success | ',
        'SBJCT_SFFIX': 'Execution',
        'PPLINE_FAIL_EXEC_SBJ_SFX': 'pipeline', 
        'PPLINE_FAIL_EXEC_SBJ_PFX': 'Failed the execution of', 
        'PPLINE_FAIL_TXT': f'''
            <h2>There was an error while running the pipeline:</h2>{space}Pipeline: {{pp_name}}{space}Start date: {{sdate}}{space}Timesnamp: {{tstamp}}
        ''',
        'PPLINE_OPER_FAIL_TXT': f'''
            <h3 style="color:red;">There was an error while running operational pipeline:</h3>{space}Pipeline: {{pp_name}}{space}Start date: {{sdate}}{space}Timesnamp: {{tstamp}}<br><br>{{error}}{e2e_footer}
        ''',
        'PPLINE_OPER_SUCCESS_TXT': f'''
            <h3>Pipeline "<i>{{pp_name}}</i>" ran successfully </h3>{space}Start date: {{sdate}}{space}Timesnamp: {{tstamp}}<br><br>{{success}}
        ''',
        'SUCCESS_OPR_MSG': f'Data Mapping run successfull for {{count_records}} records.{e2e_footer}',
        'IN_SUCCESS_OPR_MSG': f'Pipeline "{{pp_name}}" ran successfully.<br>Resumo:{space}{{errs}} Erros{space}{{warns}} Advertencias{e2e_footer}',
        'ERROR_OPR_MSG': f'Error while fetching records for {{pp_name}} at {{sdate}}{e2e_footer}',
        'IN_ERROR_OPR_MSG': f'Error wihle running pipeline "{{pp_name}}".<br>Resumo:{space}{{errs}} Erros{space}{{warns}} Advertencias{e2e_footer}',
    },
}