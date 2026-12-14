from velors import Plugin,command,on, Event


class ASDASD(Plugin):

    def on_enable(self):
        self.logger.warn("Welcome plugin enabled!ASdajsd")
        return super().on_enable()

    def on_disable(self):
        self.logger.error("Welcome plugin isnt able to disableadasjdaospdjapod")
        return super().on_disable()

    @on('player.join', phase="after") # i fa~king hate the decorator yo~blyat! 
    def join(self,eveveent: Event):
        player = eveveent.player # pro just add that faking class of PlayerJoinEvent...

        # w pro
        # and w gnerated ai txt~~Q!
        player.send_message("Welcome to the server!, yu wll de stapid hooman..!!!!")



# wtf.. is this shi~??!!!:

if __name__ == "__main__":
    ASDASD().run()