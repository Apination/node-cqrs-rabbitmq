'use strict';

const {expect} = require('chai');
const {EventEmitter} = require('events');
const amqp = require('amqplib');
const RabbitMqBus = require('../../');

const connectionString = 'amqp://localhost';

function createFakeChannel() {
	const channel = new EventEmitter();

	channel.unconfirmed = [];

	channel.prefetch = () => {};

	channel.assertQueue = queue => Promise.resolve({ queue, messageCount: 0, consumerCount: 0 });

	channel.consume = () => Promise.resolve({ consumerTag: 'example-consumer' });

	channel.assertExchange = () => Promise.resolve();

	channel.bindQueue = () => Promise.resolve();

	return channel;
}

function createFakeConnection() {
	const connection = new EventEmitter();

	connection.subChannel = createFakeChannel();

	connection.pubChannel = createFakeChannel();

	connection.createChannel = () => Promise.resolve(connection.subChannel);

	connection.createConfirmChannel = () => Promise.resolve(connection.pubChannel);

	return connection;
}

function createConnectionForcedError() {
	const error = new Error('Connection closed: 320 (CONNECTION-FORCED) with message "CONNECTION_FORCED - broker forced connection closure with reason \'shutdown\'"');

	error.code = 320;

	return error;
}

function waitForNextTick() {
	return new Promise(resolve => setImmediate(resolve));
}

describe('RabbitMqBus', function () {

	const originalConnect = amqp.connect;

	let connection;

	beforeEach(() => {
		connection = createFakeConnection();

		amqp.connect = () => Promise.resolve(connection);
	});

	afterEach(() => {
		amqp.connect = originalConnect;
	});

	it('is default export', () => {
		expect(RabbitMqBus).to.be.a('Function');
	});

	it('validates constructor arguments', () => {
		expect(() => new RabbitMqBus()).to.throw(TypeError);
	});

	it('should reject an onConnectionLost option that is not a function', () => {
		expect(() => new RabbitMqBus({ connectionString, onConnectionLost: 'exit' })).to.throw(TypeError);
	});

	describe('when the broker closes the connection', () => {

		let lostErrors;

		let bus;

		beforeEach(() => {
			lostErrors = [];

			bus = new RabbitMqBus({ connectionString, queue: 'example-queue', onConnectionLost: error => lostErrors.push(error) });

			return bus.on('exampleEvent', () => {});
		});

		it('should call onConnectionLost once with the reason the connection closed with', () => {
			const error = createConnectionForcedError();

			connection.emit('close', error);

			expect(lostErrors).to.have.length(1);

			expect(lostErrors[0]).to.equal(error);
		});

		it('should call onConnectionLost with an Error when the connection closes without a reason', () => {
			connection.emit('close');

			expect(lostErrors).to.have.length(1);

			expect(lostErrors[0]).to.be.an.instanceof(Error);
		});

		it('should call onConnectionLost when the subscribe channel closes', () => {
			connection.subChannel.emit('close');

			return waitForNextTick().then(() => {
				expect(lostErrors).to.have.length(1);

				expect(lostErrors[0]).to.be.an.instanceof(Error);
			});
		});

		it('should report the connection reason once when the subscribe channel closes before the connection', () => {
			const error = createConnectionForcedError();

			connection.subChannel.emit('close');

			connection.emit('close', error);

			return waitForNextTick().then(() => {
				expect(lostErrors).to.have.length(1);

				expect(lostErrors[0]).to.equal(error);
			});
		});

		it('should listen for close once per connection and subscribe channel when several handlers subscribe', () =>
			Promise.all([bus.on('exampleEvent', () => {}), bus.on('otherEvent', () => {})]).then(() => {
				expect(connection.listenerCount('close')).to.equal(1);

				expect(connection.subChannel.listenerCount('close')).to.equal(1);
			}));
	});

	describe('without an onConnectionLost option', () => {

		const originalExit = process.exit;

		let exitCodes;

		beforeEach(() => {
			exitCodes = [];

			process.exit = code => exitCodes.push(code);
		});

		afterEach(() => {
			process.exit = originalExit;
		});

		it('should end the process with exit code 1 when the broker closes the connection', () => {
			const bus = new RabbitMqBus({ connectionString, queue: 'example-queue' });

			return bus.on('exampleEvent', () => {}).then(() => {
				connection.emit('close', createConnectionForcedError());

				expect(exitCodes).to.deep.equal([1]);
			});
		});
	});
});
