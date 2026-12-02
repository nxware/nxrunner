
from nwebclient import util as u
import importlib.metadata as md
import importlib
import sys
import subprocess


def exec(cmd):
    print(f"Exec: {cmd}")
    result = subprocess.run(
        cmd,
        shell=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    if result.stdout:
        print(result.stdout, end="")

    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    return result.returncode

def deps_for_pkg(dist_name):
    res = []
    dist = md.distribution(dist_name)
    print(f"Runners for {dist_name}")
    for ep in dist.entry_points:
        if ep.group == 'nweb_runner':
            print(" " + ep.name + " = " + ep.value)
            try:
                cls = u.load_class(ep.value, False)
                ms = getattr(cls, 'MODULES', [])
                print("   Modules: " + str(ms) )
                res = [*res, *ms]
            except ModuleNotFoundError as e:
                print("Error importing " + e.name)
                res = [*res, e.name]
    return res


def deps():
    print("Deps")


    def list_installed_packages(self):
        """
          Default: pip, wheel, setuptools
        :return:
        """
        distributions = importlib.metadata.distributions()
        # installed_packages = []
        # for dist in distributions:
        #    args = (dist.metadata['Name'], dist.version)
        #    installed_packages.append(args)
        # installed_packages.sort()  # Sort the packages by name
        # for package_name, version in installed_packages:
        #    print(f"{package_name}=={version}")
        return distributions

    def list_runner_packages(self):
        res = []
        for pkg in self.list_installed_packages():
            for ep in pkg.entry_points:
                if ep.group == 'nweb_runner':
                    res.append(pkg)
                    break

    def get_distribution_name():
        module = __package__ or __name__.split('.')[0]
        mapping = md.packages_distributions()
        dists = mapping.get(module, [])
        return dists[0] if dists else None

    dist_name = get_distribution_name()

    if dist_name:
        dist = md.distribution(dist_name)
        for ep in dist.entry_points:
            print(ep.group, ep.name, ep.value)
    else:
        print("No Dist found")


def install(pkg):
    print(f"Install: pkg")
    try:
        importlib.import_module(pkg)
        install_deps(pkg)
    except ModuleNotFoundError:
        print("Install via pip")
        if exec(sys.executable + " -m pip install " + pkg) > 0:
            print("Error install.")
        exec(sys.executable + " -m nxrunner install_deps " + pkg)


def install_deps(pkg):
    deps = deps_for_pkg(pkg)
    print("Deps: " + str(deps))
    for dep in deps:
        exec(sys.executable + " -m pip install " + dep)
    print("Done.")


def serv():
    from nwebclient import runner as r
    from nxrunner import ui
    args = u.Args()
    args.argv.append('--rest')
    host = args.getValue('host')
    if host is not None and not args.hasFlag('HOST'):
        # nwebclient liest HOST (Gross-/Kleinschreibung), --host als Alias
        args.argv.extend(['--HOST', host])
    if args.get('server') is None and args.get('SERVER') is None:
        # Produktionsserver, Flask-Entwicklungsserver mit --server flask
        args.argv.extend(['--server', 'waitress'])
    r.run(args, ui.NxRunner())


def tui(args):
    try:
        from nxrunner import tui as t
    except ModuleNotFoundError as e:
        print(f"Modul fehlt: {e.name} -> pip install nxrunner[tui]")
        return
    t.main(args)


def help():
    print("Usage:")
    print("")
    print("  nxrunner serv            (oder: python -m nxrunner serv)")
    print("        [--host] [--port] [--web_secured 1 --web_password_hash --web_user]")
    print("  nxrunner tui             Terminal-Oberflaeche fuer einen laufenden nxrunner (REST)")
    print("        [--url http://localhost:7070 | --host --port] [--user --password]")
    print("        (oder NXRUNNER_URL, NXRUNNER_USER, NXRUNNER_PASSWORD)")
    print("  nxrunner deps")
    print("  nxrunner install pkg")
    print("")
    print("Installation via pipx:")
    print("  pipx install nxrunner")
    print("  pipx inject nxrunner <pkg>   # weitere Runner-Pakete")


def main():
    args = u.Args(read_local_only=True)
    args.shift()
    action = args.shift('run')
    match action:
        case "deps":
            deps_for_pkg("nxrunner")
        case "serv":
            serv()
        case "tui":
            tui(args)
        case 'install':
            install(args.shift('nxrunner'))
        case 'install_deps':
            install_deps(args.shift('nxrunner'))
        case _:
            print("Action: " + action)
            help()


if __name__ == "__main__":
    main()
