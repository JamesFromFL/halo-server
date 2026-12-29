import {Characteristic} from '@homebridge/hap-nodejs';
import type {Service} from '@homebridge/hap-nodejs';

/** Read stored values only. Never invoke a setter, publish, arm or enable media. */
export function liveAvailability(controller?: {streamManagements: {service: Service}[]}) {
  return (controller?.streamManagements ?? []).map(({service}, stream) => {
    const valueActive = service.testCharacteristic(Characteristic.Active)
      ? service.getCharacteristic(Characteristic.Active).value : undefined;
    const active = valueActive === true || valueActive === 1;
    const value = service.testCharacteristic(Characteristic.StreamingStatus)
      ? service.getCharacteristic(Characteristic.StreamingStatus).value : undefined;
    const data = typeof value === 'string' ? Buffer.from(value, 'base64') : undefined;
    const names = ['available', 'in-use', 'unavailable'] as const;
    const status = data?.length === 3 && data[0] === 1 && data[1] === 1 ? names[data[2]] ?? 'unknown' : 'unknown';
    return {stream, active, status};
  });
}
