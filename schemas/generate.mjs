import fs from 'node:fs';
const root=new URL('./',import.meta.url);
const token={type:'string',pattern:'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'};
const ref={type:'object',required:['id','revision'],additionalProperties:false,properties:{id:{type:'string',pattern:'^[A-Z]{1,3}[0-9]+$'},revision:{type:'string',pattern:'^R[1-9][0-9]*$'}}};
const path={type:'string',pattern:'^files/[^\\\\/]+(?:/[^\\\\/]+)*$',not:{pattern:'/\\.{1,2}(?:/|$)'}};
const recipient={type:'string',pattern:'^(?:agent:)?[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'};
const base={$schema:'https://json-schema.org/draft/2020-12/schema',type:'object'};
const doc={...base,$id:'https://agentbus.local/schemas/document.frontmatter.v1.json',required:['schema_version','id','revision','trace_id','project_id','from','to','subject','history','child_files'],properties:{schema_version:{type:'string',pattern:'^1\\.[0-9]+$'},...ref.properties,trace_id:{type:'string',pattern:'^T[1-9][0-9]*$'},project_id:{type:'string',pattern:'^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$'},task_id:{type:'string',pattern:'^TASK-[0-9]+$'},from:token,to:{type:'array',maxItems:100,uniqueItems:true,items:recipient},subject:{type:'string',minLength:1,maxLength:200},history:{type:'array',maxItems:100,uniqueItems:true,items:ref},previous_revision:ref.properties.revision,child_files:{type:'array',maxItems:100,uniqueItems:true,items:{oneOf:[path,{type:'object',required:['path'],additionalProperties:false,properties:{path,content_type:{type:'string',maxLength:128},size:{type:'integer',minimum:0},sha256:{type:'string',pattern:'^[a-f0-9]{64}$'}}}]}},created_at:{type:'string',format:'date-time'}},allOf:[{if:{properties:{revision:{not:{const:'R1'}}}},then:{required:['previous_revision']}}]};
const payloads={
 'inference.request':{subject:doc.properties.subject,input_refs:{type:'array',maxItems:100,items:ref}},
 'inference.completed':{result:ref},
 'inference.dependency.changed':{stale:ref,caused_by:ref,path_length:{type:'integer',minimum:1}},
 'result.published':{document:ref,recipients:doc.properties.to},
 'task.accepted':{attempt:{type:'integer',minimum:1},agent_id:token},
 'task.progress':{attempt:{type:'integer',minimum:1},note:{type:'string'},percent:{type:'number',minimum:0,maximum:100}},
 'task.recheck.requested':{category:{enum:['unclear','risk']},question:{type:'string',minLength:1,maxLength:8000}},
 'task.recheck.replied':{answer:{type:'string',minLength:1,maxLength:8000}},
 'task.failed':{attempt:{type:'integer',minimum:0},error:{type:'string'},retryable:{type:'boolean'},final:{type:'boolean'}},
 'task.cancel':{reason:{type:'string'}}
};
const envelope={...base,$id:'https://agentbus.local/schemas/envelope.v1.json',required:['protocol_version','message_id','type','project_id','trace_id','task_id','from','to','created_at','payload'],properties:{protocol_version:doc.properties.schema_version,message_id:{type:'string',pattern:'^(MSG-)?[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'},type:{enum:Object.keys(payloads)},project_id:doc.properties.project_id,module_id:token,trace_id:doc.properties.trace_id,task_id:doc.properties.task_id,from:{type:'object',required:['agent_id','role'],properties:{agent_id:token,role:token},additionalProperties:false},to:{oneOf:[{type:'object',required:['agent_id'],properties:{agent_id:token},additionalProperties:false},{type:'object',required:['role'],properties:{role:token},additionalProperties:false}]},document:ref,in_reply_to:{type:['string','null']},created_at:{type:'string',format:'date-time'},deadline:{type:['string','null'],format:'date-time'},attempt:{type:'integer',minimum:0},delegation_depth:{type:'integer',minimum:0,maximum:20},max_attempts:{type:'integer',minimum:1,maximum:5},payload:{type:'object'}},allOf:[{if:{properties:{type:{enum:['inference.request','inference.completed','inference.dependency.changed','result.published']}}},then:{required:['document']}},{if:{properties:{type:{enum:['inference.completed','task.failed']}}},then:{required:['in_reply_to'],properties:{in_reply_to:{type:'string',minLength:1}}}},...Object.keys(payloads).map(type=>({if:{properties:{type:{const:type}}},then:{properties:{payload:{$ref:`events/${type}.v1.json`}}}}))]};
const schemas={'document.frontmatter.v1.json':doc,'envelope.v1.json':envelope};
for(const [type,properties]of Object.entries(payloads))schemas[`events/${type}.v1.json`]={...base,$id:`https://agentbus.local/schemas/events/${type}.v1.json`,properties,required:Object.keys(properties).filter(k=>!['note','percent'].includes(k)),additionalProperties:false};
for(const [name,schema]of Object.entries(schemas)){
  const contents=JSON.stringify(schema,null,2)+'\n';
  fs.writeFileSync(new URL(name,root),contents);
  fs.writeFileSync(new URL(`../sdk/python/agentbus/schemas/${name}`,root),contents);
}
const python=(name)=>name.replaceAll('.','_').replaceAll('-','_');
const modelName=(name)=>python(name).replace(/(^|_)([a-z0-9])/g,(_,__,c)=>c.toUpperCase());
const annotation=(schema)=>{
  if(schema.oneOf){
    const options=schema.oneOf.map(annotation);
    return [...new Set(options)].join(' | ');
  }
  if(schema.type==='array') return `list[${annotation(schema.items)}]`;
  if(schema.type==='object' && schema.properties?.id && schema.properties?.revision) return 'Reference';
  if(schema.type==='object' && schema.properties?.path) return 'ChildFile';
  if(schema.type==='object' && schema.properties?.agent_id && schema.properties?.role) return 'Sender';
  if(schema.type==='object' && schema.properties?.agent_id) return 'AgentEndpoint';
  if(schema.type==='object' && schema.properties?.role) return 'RoleEndpoint';
  if(schema.type==='integer') return 'int';
  if(schema.type==='number') return 'float';
  if(schema.type==='boolean') return 'bool';
  return 'str';
};
const fieldLines=(properties,required=[])=>Object.entries(properties).map(([name,schema])=>{
  const rawAttr=python(name);
  const attr=rawAttr==='from'?'from_':rawAttr;
  const alias=attr===name?'':`, alias=${JSON.stringify(name)}`;
  const optional=required.includes(name)?'': ' | None';
  const value=required.includes(name)?` = Field(...${alias})`: ` = Field(None${alias})`;
  return `    ${attr}: ${annotation(schema)}${optional}${value}`;
});
const documentFields=fieldLines(doc.properties,doc.required);
const envelopeFields=fieldLines(
  Object.fromEntries(Object.entries(envelope.properties).filter(([name])=>!['type','payload'].includes(name))),
  envelope.required
);
const payloadModels=Object.entries(payloads).map(([type,properties])=>{
  const className=modelName(type)+'Payload';
  const required=Object.keys(properties).filter(k=>!['note','percent'].includes(k));
  return [`class ${className}(StrictProtocolModel):`,...fieldLines(properties,required),''].join('\n');
});
const envelopeModels=Object.keys(payloads).map(type=>{
  return `class ${modelName(type)}Envelope(EnvelopeBase):\n    type: Literal[${JSON.stringify(type)}]\n    payload: ${modelName(type)}Payload\n`;
});
const pythonModels=`"""Generated from JSON Schema by schemas/generate.mjs; do not edit."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter


class ProtocolModel(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    def __getitem__(self, key: str) -> Any:
        return getattr(self, "from_" if key == "from" else key)

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, "from_" if key == "from" else key, default)


class StrictProtocolModel(ProtocolModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Reference(StrictProtocolModel):
    id: str
    revision: str


class ChildFile(StrictProtocolModel):
    path: str
    content_type: str | None = None
    size: int | None = None
    sha256: str | None = None


class DocumentMetadata(ProtocolModel):
${documentFields.join('\n')}


class AgentEndpoint(StrictProtocolModel):
    agent_id: str


class RoleEndpoint(StrictProtocolModel):
    role: str


class Sender(StrictProtocolModel):
    agent_id: str
    role: str


${payloadModels.join('\n')}
class EnvelopeBase(ProtocolModel):
${envelopeFields.join('\n')}


${envelopeModels.join('\n')}
EventEnvelope = Annotated[
    ${Object.keys(payloads).map(type=>modelName(type)+'Envelope').join('\n    | ')},
    Field(discriminator="type"),
]

EVENT_ADAPTER = TypeAdapter(EventEnvelope)
`;
fs.writeFileSync(new URL('../sdk/python/agentbus/models_generated.py',root),pythonModels);
// Embed the same contracts in the Go binary; no runtime working-directory dependency.
const width=Math.max(...Object.keys(schemas).map(name=>JSON.stringify(name).length));
const go='// Code generated by schemas/generate.mjs; DO NOT EDIT.\npackage protocol\n\nvar contracts = map[string]string{\n'+Object.entries(schemas).map(([n,s])=>'\t'+(JSON.stringify(n)+':').padEnd(width+2)+'`'+JSON.stringify(s)+'`,').join('\n')+'\n}\n';
fs.writeFileSync(new URL('../registry/internal/protocol/contracts_generated.go',root),go);
const fm=(id,revision,history,extra={})=>({schema_version:'1.0',id,revision,project_id:'PROJECT-001',trace_id:'T1',task_id:'TASK-1',from:id.startsWith('M')?'manager':'planner',to:['reviewer'],subject:'Example result',history,child_files:[],...extra});
const markdown=m=>'---\n'+Object.entries(m).map(([k,v])=>`${k}: ${JSON.stringify(v)}`).join('\n')+'\n---\n\n# Result\n\nContent is inert data.\r\n';
const write=(folder,name,value)=>fs.writeFileSync(new URL(`vectors/${folder}/${name}`,root),value);
write('valid','M1-R1.md',markdown(fm('M1','R1',[])));
write('valid','P1-R1.md',markdown(fm('P1','R1',[{id:'M1',revision:'R1'}])));
write('valid','P1-R2.md',markdown(fm('P1','R2',[{id:'M1',revision:'R2'}],{previous_revision:'R1'})));
const bad={float_version:fm('P1','R1',[],{schema_version:1.0}),unknown_major:fm('P1','R1',[],{schema_version:'2.0'}),traversal:fm('P1','R1',[],{child_files:['files/../secret']}),duplicate_history:fm('P1','R1',[{id:'M1',revision:'R1'},{id:'M1',revision:'R1'}]),subject_injection:fm('P1','R1',[],{project_id:'P.*'}),missing_previous:fm('P1','R2',[]),self_reference:fm('P1','R1',[{id:'P1',revision:'R1'}])};
for(const [n,m]of Object.entries(bad)){write('invalid',n+'.md',markdown(m));write('invalid',n+'.expect','InvalidDocument\n');}
for(const [n,s]of Object.entries({duplicate_keys:'subject: a\nsubject: b',alias:'value: &a [1]\nother: *a',tag:'value: !!python/object {}'})){write('invalid',n+'.md','---\n'+s+'\n---\nbody');write('invalid',n+'.expect','UnsafeYAML\n');}
const evt={protocol_version:'1.0',message_id:'8fa491f2-4221-4e85-bd96-a05d2eb16893',type:'inference.request',project_id:'PROJECT-001',module_id:'default',trace_id:'T1',task_id:'TASK-1',from:{agent_id:'manager-1',role:'manager'},to:{role:'planner'},document:{id:'M1',revision:'R1'},created_at:'2026-11-23T06:37:32Z',payload:{subject:'Plan it',input_refs:[{id:'M1',revision:'R1'}]}};
write('valid','request.json',JSON.stringify(evt));write('invalid','envelope.json',JSON.stringify({...evt,to:{role:'planner',agent_id:'x'}}));write('invalid','envelope.expect','InvalidEnvelope\n');
