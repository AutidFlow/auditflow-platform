// The copies of a service that the loader sends to. The name of a service leads
// to any of its copies, and an open connection stays with one of them. To know
// the share of each copy, the loader calls every copy by the name of its container.
export function hosts(service, copies, project) {
  if (copies === 1) return [service];
  if (!project) throw Error('Several copies need PROJECT, which is part of their names');
  return Array.from({length: copies}, (_, i) => `${project}-${service}-${i + 1}`);
}

// Takes the copies in turn and counts what each of them answered.
export function share(copies) {
  let turn = 0;
  const counts = Array(copies).fill(0);
  return {counts, next: () => turn++ % copies, answered: copy => { counts[copy]++; }};
}

// Only a measured run sets these. Every other run has one copy.
const {INTAKE_COPIES, GATEWAY_COPIES, PROJECT} = process.env;
export const intakes = hosts('ingestion-service', Number(INTAKE_COPIES || 1), PROJECT).map(host => `http://${host}:8081/api/v1/events`);
export const gateways = hosts('api-gateway-service', Number(GATEWAY_COPIES || 1), PROJECT).map(host => `http://${host}:8080/api/v1`);
