/** @typedef {{id:number, title:string, payload:object, author:string}} BusinessCase */
/** @typedef {{id:number, case_id:number, status:'queued'|'running'|'complete'|'failed'}} Run */
/** @typedef {{id:number, run_id:number, digest:string, report:{summary:string, metrics:object, sections:Array}}} Evidence */
/** @typedef {{evidence_id:number, run_id:number, streams:Array, handovers:Array}} HandoverStatus */
/** @typedef {{evidence_id:number, run_id:number, signs:Array<{分区流:string, 牌面编号:string, 来源机号:string, 来源序号:number}>}} SignSources */
