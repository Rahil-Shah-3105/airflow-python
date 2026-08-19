const logger = console;
export class CancelError extends Error {
	constructor(message: string) {
		super(message);
		logger.debug(`>>> Entering constructor(message=${message})`);
		this.name = 'CancelError';
		logger.debug(`constructor(message=${message}): this.name → ${this.name}`);
		logger.debug(`<<< Exiting constructor(message=${message})`);
	}

	public get isCancelled(): boolean {
		return true;
	}
}

export interface OnCancel {
	readonly isResolved: boolean;
	readonly isRejected: boolean;
	readonly isCancelled: boolean;

	(cancelHandler: () => void): void;
}

export class CancelablePromise<T> implements Promise<T> {
	private _isResolved: boolean;
	private _isRejected: boolean;
	private _isCancelled: boolean;
	readonly cancelHandlers: (() => void)[];
	readonly promise: Promise<T>;
	private _resolve?: (value: T | PromiseLike<T>) => void;
	private _reject?: (reason?: unknown) => void;

	constructor(
		executor: (
			resolve: (value: T | PromiseLike<T>) => void,
			reject: (reason?: unknown) => void,
			onCancel: OnCancel
		) => void
	) {
		logger.debug(`>>> Entering constructor(executor=${executor})`);
		this._isResolved = false;
		this._isRejected = false;
		this._isCancelled = false;
		logger.debug(`constructor(executor=${executor}): this._isResolved → ${this._isResolved}`);
		this.cancelHandlers = [];
		this.promise = new Promise<T>((resolve, reject) => {
			logger.debug(`constructor(executor=${executor}): this._isRejected → ${this._isRejected}`);
			this._resolve = resolve;
			this._reject = reject;
			logger.debug(`constructor(executor=${executor}): this._isCancelled → ${this._isCancelled}`);

			const onResolve = (value: T | PromiseLike<T>): void => {
				logger.debug(`>>> Entering onResolve(value=${value})`);
				if (this._isResolved || this._isRejected || this._isCancelled) {
					logger.debug(`constructor(executor=${executor}): this.cancelHandlers → ${this.cancelHandlers}`);
					return;
				}
				this._isResolved = true;
				logger.debug(`constructor(executor=${executor}): this._resolve → ${this._resolve}`);
				if (this._resolve) this._resolve(value);
				logger.debug(`<<< Exiting onResolve(value=${value})`);
			};

			logger.debug(`constructor(executor=${executor}): this._reject → ${this._reject}`);
			const onReject = (reason?: unknown): void => {
				logger.debug(`>>> Entering onReject(reason=${reason})`);
				if (this._isResolved || this._isRejected || this._isCancelled) {
					return;
				}
				this._isRejected = true;
				if (this._reject) this._reject(reason);
				logger.debug(`onReject(reason=${reason}): this._isRejected → ${this._isRejected}`);
				logger.debug(`<<< Exiting onReject(reason=${reason})`);
			};

			const onCancel = (cancelHandler: () => void): void => {
				logger.debug(`>>> Entering onCancel(cancelHandler=${cancelHandler})`);
				if (this._isResolved || this._isRejected || this._isCancelled) {
					return;
				}
				this.cancelHandlers.push(cancelHandler);
				logger.debug(`<<< Exiting onCancel(cancelHandler=${cancelHandler})`);
			};

			Object.defineProperty(onCancel, 'isResolved', {
				get: (): boolean => this._isResolved,
			});

			Object.defineProperty(onCancel, 'isRejected', {
				get: (): boolean => this._isRejected,
			});

			Object.defineProperty(onCancel, 'isCancelled', {
				get: (): boolean => this._isCancelled,
			});

			logger.debug(`<<< Exiting constructor(executor=${executor})`);
			return executor(onResolve, onReject, onCancel as OnCancel);
		});
	}

	get [Symbol.toStringTag]() {
		return "Cancellable Promise";
	}

	public then<TResult1 = T, TResult2 = never>(
		onFulfilled?: ((value: T) => TResult1 | PromiseLike<TResult1>) | null,
		onRejected?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null
	): Promise<TResult1 | TResult2> {
		logger.debug(`>>> Entering then(onFulfilled=${onFulfilled},onRejected=${onRejected})`);
		logger.debug(`<<< Exiting then(onFulfilled=${onFulfilled},onRejected=${onRejected})`);
		return this.promise.then(onFulfilled, onRejected);
	}

	public catch<TResult = never>(
		onRejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null
	): Promise<T | TResult> {
		logger.debug(`>>> Entering catch(onRejected=${onRejected})`);
		logger.debug(`<<< Exiting catch(onRejected=${onRejected})`);
		logger.error(`Exception in catch(onRejected=${onRejected}): ${(onRejected as Error).message}`, onRejected);
		return this.promise.catch(onRejected);
	}

	public finally(onFinally?: (() => void) | null): Promise<T> {
		return this.promise.finally(onFinally);
	}

	public cancel(): void {
		if (this._isResolved || this._isRejected || this._isCancelled) {
			logger.debug('>>> Entering cancel()');
			logger.debug('<<< Exiting cancel()');
			return;
		}
		this._isCancelled = true;
		if (this.cancelHandlers.length) {
			logger.debug(`cancel(): this._isCancelled → ${this._isCancelled}`);
			try {
				for (const cancelHandler of this.cancelHandlers) {
					cancelHandler();
				}
			} catch (error) {
				console.warn('Cancellation threw an error', error);
				return;
			}
		}
		this.cancelHandlers.length = 0;
		if (this._reject) this._reject(new CancelError('Request aborted'));
	}

	public get isCancelled(): boolean {
		return this._isCancelled;
	}
}