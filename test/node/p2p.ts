import http from 'node:http'
import { expect } from 'aegir/chai'
import { create as httpClient } from '../../src/index.ts'
import type { KuboRPCClient } from '../../src/index.ts'

describe('.p2p', function () {
  let server: http.Server
  let ipfs: KuboRPCClient
  let method: string | undefined
  let requestUrl: string | undefined
  let authorization: string | undefined
  let responseBody: string
  let foregroundResponse: boolean
  let responseEnded: boolean
  let releaseForegroundResponse: (() => void) | undefined

  beforeEach(async () => {
    method = undefined
    requestUrl = undefined
    authorization = undefined
    responseBody = JSON.stringify({
      Address: '/ip4/127.0.0.1/tcp/4001',
      Protocol: '/x/test/1.0.0',
      Status: 'success'
    })
    foregroundResponse = false
    responseEnded = false
    releaseForegroundResponse = undefined
    server = http.createServer((req, res) => {
      method = req.method
      requestUrl = req.url
      authorization = req.headers.authorization
      req.resume()
      req.on('end', () => {
        if (foregroundResponse) {
          res.writeHead(200, {
            'content-type': 'application/json',
            'x-chunked-output': '1'
          })
          res.write(JSON.stringify({
            Address: '/ip4/127.0.0.1/tcp/4001',
            Protocol: '/x/test/1.0.0',
            Status: 'starting'
          }) + '\n')
          releaseForegroundResponse = () => {
            res.write(JSON.stringify({
              Address: '/ip4/127.0.0.1/tcp/4001',
              Protocol: '/x/test/1.0.0',
              Status: 'listening'
            }) + '\n')
            responseEnded = true
            res.end()
          }
          return
        }

        res.writeHead(200, { 'content-type': 'application/json' })
        responseEnded = true
        res.end(responseBody)
      })
    })
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
    const address = server.address()
    if (address == null || typeof address === 'string') {
      throw new Error('no port')
    }
    ipfs = httpClient({
      url: `http://127.0.0.1:${address.port}`,
      http2: 'never'
    })
  })

  afterEach(async () => {
    if (!responseEnded) {
      releaseForegroundResponse?.()
    }
    await ipfs.close()
    server.closeAllConnections()
    await new Promise<void>(resolve => server.close(() => { resolve() }))
  })

  it('creates a libp2p service', async () => {
    const protocol = '/x/test/1.0.0'
    const targetAddress = '/ip4/127.0.0.1/tcp/4001'
    const result = await ipfs.p2p.listen(protocol, targetAddress, {
      allowCustomProtocol: true,
      reportPeerId: true,
      foreground: false
    })

    expect(result).to.deep.equal({
      address: targetAddress,
      protocol,
      status: 'success'
    })
    expect(method).to.equal('POST')
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.pathname).to.equal('/api/v0/p2p/listen')
    expect(url.searchParams.getAll('arg')).to.deep.equal([protocol, targetAddress])
    expect(url.searchParams.get('allow-custom-protocol')).to.equal('true')
    expect(url.searchParams.get('report-peer-id')).to.equal('true')
    expect(url.searchParams.get('foreground')).to.equal('false')
  })

  it('omits optional listen flags by default', async () => {
    await ipfs.p2p.listen('/x/test/1.0.0', '/ip4/127.0.0.1/tcp/4001')

    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.searchParams.has('allow-custom-protocol')).to.be.false()
    expect(url.searchParams.has('report-peer-id')).to.be.false()
    expect(url.searchParams.has('foreground')).to.be.false()
  })

  it('handles an empty listen success response', async () => {
    responseBody = ''

    const result = await ipfs.p2p.listen('/x/test/1.0.0', '/ip4/127.0.0.1/tcp/4001')

    expect(result).to.be.undefined()
  })

  it('streams foreground listen status responses', async () => {
    foregroundResponse = true
    const protocol = '/x/test/1.0.0'
    const targetAddress = '/ip4/127.0.0.1/tcp/4001'
    const statuses = ipfs.p2p.listen(protocol, targetAddress, { foreground: true })
    const iterator = statuses[Symbol.asyncIterator]()

    const first = await iterator.next()
    expect(first.value).to.deep.equal({
      address: targetAddress,
      protocol,
      status: 'starting'
    })
    expect(responseEnded).to.be.false()

    releaseForegroundResponse?.()
    const second = await iterator.next()
    expect(second.value).to.deep.equal({
      address: targetAddress,
      protocol,
      status: 'listening'
    })
    expect((await iterator.next()).done).to.be.true()
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.searchParams.get('foreground')).to.equal('true')
  })

  it('forwards connections to a libp2p service', async () => {
    responseBody = ''
    const protocol = '/x/test/1.0.0'
    const listenAddress = '/ip4/127.0.0.1/tcp/4001'
    const targetAddress = '/p2p/12D3KooWDcGYAy1nsf6LdWdad1io9t2JreigtUPRmeUj4FDYxZ8h'
    const result = await ipfs.p2p.forward(protocol, listenAddress, targetAddress, {
      allowCustomProtocol: true,
      foreground: false
    })

    expect(result).to.be.undefined()
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.pathname).to.equal('/api/v0/p2p/forward')
    expect(url.searchParams.getAll('arg')).to.deep.equal([protocol, listenAddress, targetAddress])
    expect(url.searchParams.get('allow-custom-protocol')).to.equal('true')
    expect(url.searchParams.get('foreground')).to.equal('false')
  })

  it('streams foreground forward status responses', async () => {
    foregroundResponse = true
    const statuses = ipfs.p2p.forward(
      '/x/test/1.0.0',
      '/ip4/127.0.0.1/tcp/4001',
      '/p2p/12D3KooWDcGYAy1nsf6LdWdad1io9t2JreigtUPRmeUj4FDYxZ8h',
      { foreground: true }
    )
    const iterator = statuses[Symbol.asyncIterator]()

    expect((await iterator.next()).value).to.have.property('status', 'starting')
    releaseForegroundResponse?.()
    expect((await iterator.next()).value).to.have.property('status', 'listening')
    expect((await iterator.next()).done).to.be.true()
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.searchParams.get('foreground')).to.equal('true')
  })

  it('closes listeners and returns the count', async () => {
    responseBody = '2\n'
    const result = await ipfs.p2p.close({
      all: false,
      protocol: '/x/test/1.0.0',
      listenAddress: '/ip4/127.0.0.1/tcp/4001',
      targetAddress: '/ip4/127.0.0.1/tcp/4002'
    })

    expect(result).to.equal(2)
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.pathname).to.equal('/api/v0/p2p/close')
    expect(url.searchParams.get('all')).to.equal('false')
    expect(url.searchParams.get('protocol')).to.equal('/x/test/1.0.0')
    expect(url.searchParams.get('listen-address')).to.equal('/ip4/127.0.0.1/tcp/4001')
    expect(url.searchParams.get('target-address')).to.equal('/ip4/127.0.0.1/tcp/4002')
  })

  it('lists listeners', async () => {
    responseBody = JSON.stringify({
      Listeners: [{
        Protocol: '/x/test/1.0.0',
        ListenAddress: '/ip4/127.0.0.1/tcp/4001',
        TargetAddress: '/ip4/127.0.0.1/tcp/4002'
      }]
    })
    const result = await ipfs.p2p.ls({ headers: true })

    expect(result).to.deep.equal([{
      protocol: '/x/test/1.0.0',
      listenAddress: '/ip4/127.0.0.1/tcp/4001',
      targetAddress: '/ip4/127.0.0.1/tcp/4002'
    }])
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.pathname).to.equal('/api/v0/p2p/ls')
    expect(url.searchParams.get('headers')).to.equal('true')
  })

  it('normalizes a null listener list and keeps HTTP headers out of the query', async () => {
    responseBody = JSON.stringify({ Listeners: null })
    const result = await ipfs.p2p.ls({
      headers: { authorization: 'Bearer test' }
    })

    expect(result).to.deep.equal([])
    expect(authorization).to.equal('Bearer test')
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.searchParams.has('headers')).to.be.false()
  })

  it('lists streams', async () => {
    responseBody = JSON.stringify({
      Streams: [{
        HandlerID: 12345,
        OriginAddress: '/ip4/127.0.0.1/tcp/4001',
        Protocol: '/x/test/1.0.0',
        TargetAddress: '/ip4/127.0.0.1/tcp/4002'
      }]
    })
    const result = await ipfs.p2p.stream.ls({ headers: false })

    expect(result).to.deep.equal([{
      handlerId: '12345',
      originAddress: '/ip4/127.0.0.1/tcp/4001',
      protocol: '/x/test/1.0.0',
      targetAddress: '/ip4/127.0.0.1/tcp/4002'
    }])
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.pathname).to.equal('/api/v0/p2p/stream/ls')
    expect(url.searchParams.get('headers')).to.equal('false')
  })

  it('normalizes a null stream list', async () => {
    responseBody = JSON.stringify({ Streams: null })

    const result = await ipfs.p2p.stream.ls()

    expect(result).to.deep.equal([])
  })

  it('closes all streams without an id', async () => {
    responseBody = ''
    const result = await ipfs.p2p.stream.close({ all: true })

    expect(result).to.be.undefined()
    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.pathname).to.equal('/api/v0/p2p/stream/close')
    expect(url.searchParams.getAll('arg')).to.deep.equal([])
    expect(url.searchParams.get('all')).to.equal('true')
  })

  it('closes a stream by id', async () => {
    responseBody = ''
    await ipfs.p2p.stream.close('stream-id', { all: false })

    const url = new URL(requestUrl ?? '', 'http://localhost')
    expect(url.searchParams.getAll('arg')).to.deep.equal(['stream-id'])
    expect(url.searchParams.get('all')).to.equal('false')
  })
})
