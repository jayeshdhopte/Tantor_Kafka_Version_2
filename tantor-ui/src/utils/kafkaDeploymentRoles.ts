export type RoleChoice = 'broker_controller' | 'broker' | 'controller' | 'separate' | 'broker_zookeeper' | 'zookeeper';

export const KRAFT_ROLE_OPTIONS = [
  {
    id: 'broker_controller',
    label: 'Broker + Controller',
    detail: 'One combined Kafka process using server.properties.',
  },
  {
    id: 'broker',
    label: 'Broker',
    detail: 'Broker process only using broker.properties.',
  },
  {
    id: 'controller',
    label: 'Controller',
    detail: 'Controller process only using controller.properties.',
  },
  {
    id: 'separate',
    label: 'Broker + Controller (separate processes)',
    detail: 'Two JVMs on the same VM using broker.properties and controller.properties.',
  },
] as const;

export const ZOOKEEPER_ROLE_OPTIONS: Array<{ id: RoleChoice; label: string; detail: string }> = [
  {
    id: 'broker_zookeeper',
    label: 'Broker + ZooKeeper',
    detail: 'Two JVM services on one VM using server.properties and zookeeper.properties.',
  },
  {
    id: 'broker',
    label: 'Broker',
    detail: 'Broker process only using server.properties.',
  },
  {
    id: 'zookeeper',
    label: 'ZooKeeper',
    detail: 'ZooKeeper process only using zookeeper.properties.',
  },
];

export type AddNodeRole = Exclude<typeof KRAFT_ROLE_OPTIONS[number]['id'], 'broker_controller'>;

export const ADD_NODE_ROLES = KRAFT_ROLE_OPTIONS.filter(role => role.id !== 'broker_controller');

export const ADD_NODE_STEPS = ['Node Details', 'Topology & Configuration Preview'];

export function observedControllerCount(checks?: { code: string; observed: unknown }[]) {
  const observed = checks?.find(check => check.code === 'C02')?.observed;
  if (typeof observed !== 'object' || observed === null || !('voterCount' in observed)) return undefined;
  const count = observed.voterCount;
  return typeof count === 'number' && Number.isSafeInteger(count) && count > 0 ? count : undefined;
}
