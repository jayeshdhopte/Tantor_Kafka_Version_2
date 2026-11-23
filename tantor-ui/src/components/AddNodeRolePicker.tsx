import { ADD_NODE_ROLES, type AddNodeRole } from '../utils/kafkaDeploymentRoles';

export function AddNodeRolePicker({ role, onChange, disabled, external }: {
  role: AddNodeRole;
  onChange: (role: AddNodeRole) => void;
  disabled: boolean;
  external?: boolean;
}) {
  return <fieldset className="add-node-roles" disabled={disabled}>
    <legend className="add-node-field-heading">Kafka role</legend>
    {ADD_NODE_ROLES.map(option => <label key={option.id} className={role === option.id ? 'add-node-role selected' : 'add-node-role'}>
      <span><input type="radio" name="add-node-role" value={option.id} checked={role === option.id}
        onChange={() => onChange(option.id)} /><strong>{option.label}</strong></span>
      <p>{option.detail}</p>
      {external && option.id !== 'broker' && <small>Requires a dynamic KRaft quorum.</small>}
    </label>)}
  </fieldset>;
}
