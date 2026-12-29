import type {CameraEvent} from './ring-events.ts';
import type {QualificationControl} from './qualification-control.ts';

/** The worker already deduplicates. Keep only bounded normalized notifications
 * until publication, never a payload or a promise to open media later. */
export class QualificationEvents {
  #queued: CameraEvent[] = [];
  #deliver?: (event: CameraEvent) => void;
  #cameraId: string;
  #wall: () => number;
  #discard: (reason: string) => void;
  #grant?: {sequence: number; wall: number};

  constructor(cameraId: string, discard: (reason: string) => void, wall = Date.now) {
    this.#cameraId = cameraId;
    this.#wall = wall;
    this.#discard = discard;
  }

  accept(event: CameraEvent): void {
    if (event.cameraId !== this.#cameraId) return this.#discard('scope');
    const age = this.#wall() - (event.occurredAtMs ?? NaN);
    if (!Number.isFinite(age) || age > 30_000 || age < -5000) return this.#discard('stale');
    if (this.#deliver) return this.#deliver(event);
    if (this.#queued.length === 16) {
      this.#queued.shift();
      this.#discard('startup-overflow');
    }
    this.#queued.push(event);
  }

  published(deliver: (event: CameraEvent) => void): void {
    this.#deliver = deliver;
    for (const event of this.#queued.splice(0)) this.accept(event);
  }

  armed(control: QualificationControl): void {
    this.#grant = {sequence: control.snapshot().armsUsed, wall: this.#wall()};
  }

  permits(event: CameraEvent, control: QualificationControl): boolean {
    const active = control.snapshot(), grant = this.#grant;
    const occurred = event.occurredAtMs;
    // The epoch check also covers a notification delayed inside the worker.
    // Reject future timestamps for media even within notification clock tolerance.
    return !!grant && active.state === 'armed' && active.armsUsed === grant.sequence &&
      active.armedAtMs !== undefined && event.receivedAtMs >= active.armedAtMs &&
      event.cameraId === this.#cameraId && occurred !== undefined && occurred >= grant.wall &&
      occurred <= this.#wall() && event.sourceAgeMs >= 0 && control.allowed('recording');
  }
}
