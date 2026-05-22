from prisma import Prisma, register
from prisma.errors import ClientAlreadyRegisteredError


class PrismaClientManager:
    def __init__(self) -> None:
        self.client: Prisma | None = None

    async def connect(self) -> Prisma:
        if self.client is None:
            self.client = Prisma()
            await self.client.connect()
            try:
                register(self.client)
            except ClientAlreadyRegisteredError:
                pass
            print("[INFO] Prisma client connected")
        return self.client

    async def disconnect(self) -> None:
        if self.client is not None:
            await self.client.disconnect()
            print("[INFO] Prisma client disconnected")
            self.client = None
