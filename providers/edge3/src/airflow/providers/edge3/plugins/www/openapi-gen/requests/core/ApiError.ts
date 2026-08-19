import type { ApiRequestOptions } from './ApiRequestOptions';
import type { ApiResult } from './ApiResult';
const logger = console;

export class ApiError extends Error {
	public readonly url: string;
	public readonly status: number;
	public readonly statusText: string;
	public readonly body: unknown;
	public readonly request: ApiRequestOptions;

	constructor(request: ApiRequestOptions, response: ApiResult, message: string) {
		super(message);
		logger.debug(`>>> Entering constructor(request=${request},response=${response},message=${message})`);

		this.name = 'ApiError';
		this.url = response.url;
		this.status = response.status;
		logger.debug(`constructor(request=${request},response=${response},message=${message}): this.name → ${this.name}`);
		this.statusText = response.statusText;
		this.body = response.body;
		this.request = request;
		logger.debug(`constructor(request=${request},response=${response},message=${message}): this.request → ${this.request}`);
		logger.debug(`<<< Exiting constructor(request=${request},response=${response},message=${message})`);
	}
}