"""Common foreground/acceptance server runner; host is prepared before the loop."""
async def serve_host(host, *, port=8000, sockets=None, server_class=None):
    try:
        import uvicorn
        from .api import create_app
        cls = server_class or uvicorn.Server
        server = cls(uvicorn.Config(create_app(host), host='127.0.0.1', port=port,
            workers=1, reload=False, access_log=False, log_level='warning', loop='asyncio',
            lifespan='on', ws='none'))
        await server.serve(sockets=sockets)
        # uvicorn logs startup failures rather than always raising them.
        if not server.started:
            raise RuntimeError('product server startup failed')
    finally:
        await host.close()
